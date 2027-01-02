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
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.GeoHashes;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableReaderMetadata;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.arr.ArrayTypeDriver;
import io.questdb.cairo.arr.NoopArrayWriteState;
import io.questdb.cairo.arr.VarcharArrayParser;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.BindVariableService;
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
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.Decimals;
import io.questdb.std.FiberLocal;
import io.questdb.std.FlyweightMessageContainer;
import io.questdb.std.IntList;
import io.questdb.std.Long256;
import io.questdb.std.Long256Impl;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.Uuid;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8s;
import io.questdb.test.cairo.TestTableReaderRecordCursor;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;


public class BatchEngineHashJoinTest extends AbstractBatchEngineTest {
    @Test
    public void testAggregateManyGroupsAcrossBatchesAndFrames() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            final TableData t = TableData.read(engine, "all_types");
            final int cBool = t.col("a_boolean");
            final int cShort = t.col("a_short");
            final int cInt = t.col("a_int");
            final int cLong = t.col("a_long");
            final int cDouble = t.col("a_double");
            final int cStr = t.col("a_string");
            final int cVar = t.col("a_varchar");
            final int cSym = t.col("a_symbol");

            // Q1: SELECT a_long, a_int, count() c, sum(a_double) s, first(a_varchar) f, count_distinct(a_short) cd FROM all_types
            final LinkedHashMap<String, Object[]> g1 = new LinkedHashMap<>();
            // Q2: SELECT a_varchar, a_string, count() c, max(a_long) m FROM all_types
            final LinkedHashMap<String, Object[]> g2 = new LinkedHashMap<>();
            // Q3: SELECT a_int, count() c FROM all_types WHERE a_boolean
            final LinkedHashMap<Integer, Long> g3 = new LinkedHashMap<>();
            // Q4: SELECT count() c, sum(a_long) s, count_distinct(a_varchar) cd, last(a_symbol) l FROM all_types
            long q4Count = 0;
            long q4SumLong = 0;
            boolean q4HasLong = false;
            final HashSet<String> q4DistinctVar = new HashSet<>();
            String q4LastSym = "";

            for (int r = 0; r < t.rowCount; r++) {
                final long aLong = t.getLong(r, cLong);
                final boolean aLongNull = t.isNull[r][cLong];
                final int aInt = t.getInt(r, cInt);
                final double aDouble = t.getDouble(r, cDouble);
                final boolean aDoubleNull = t.isNull[r][cDouble];
                final short aShort = t.getShort(r, cShort);
                final String aVar = t.getStr(r, cVar);
                final String aStr = t.getStr(r, cStr);

                final String k1 = aLong + "\t" + aInt;
                Object[] s1 = g1.get(k1);
                if (s1 == null) {
                    final HashSet<Short> shorts = new HashSet<>();
                    shorts.add(aShort);
                    s1 = new Object[]{
                            t.printed[r][cLong], t.printed[r][cInt],
                            1L, aDoubleNull ? 0.0 : aDouble, !aDoubleNull, t.printed[r][cVar], shorts
                    };
                    g1.put(k1, s1);
                } else {
                    s1[2] = (Long) s1[2] + 1L;
                    if (!aDoubleNull) {
                        s1[3] = (Double) s1[3] + aDouble;
                        s1[4] = true;
                    }
                    @SuppressWarnings("unchecked") final HashSet<Short> shorts = (HashSet<Short>) s1[6];
                    shorts.add(aShort);
                }

                final String k2 = (aVar == null ? "\0N" : "\0V" + aVar) + "\1" + (aStr == null ? "\0N" : "\0V" + aStr);
                Object[] s2 = g2.get(k2);
                if (s2 == null) {
                    s2 = new Object[]{
                            t.printed[r][cVar], t.printed[r][cStr],
                            1L, aLongNull ? Numbers.LONG_NULL : aLong, !aLongNull
                    };
                    g2.put(k2, s2);
                } else {
                    s2[2] = (Long) s2[2] + 1L;
                    if (!aLongNull) {
                        if (!(Boolean) s2[4] || aLong > (Long) s2[3]) {
                            s2[3] = aLong;
                            s2[4] = true;
                        }
                    }
                }

                if (t.getBool(r, cBool)) {
                    g3.merge(aInt, 1L, Long::sum);
                }

                q4Count++;
                if (!aLongNull) {
                    q4SumLong += aLong;
                    q4HasLong = true;
                }
                if (aVar != null) {
                    q4DistinctVar.add(aVar);
                }
                q4LastSym = t.printed[r][cSym];
            }

            final StringBuilder e1 = new StringBuilder("a_long\ta_int\tc\ts\tf\tcd\n");
            for (Object[] s1 : g1.values()) {
                @SuppressWarnings("unchecked") final HashSet<Short> shorts = (HashSet<Short>) s1[6];
                e1.append(s1[0]).append('\t').append(s1[1]).append('\t').append(s1[2]).append('\t')
                        .append((Boolean) s1[4] ? formatDouble((Double) s1[3]) : "null").append('\t')
                        .append(s1[5]).append('\t').append(shorts.size()).append('\n');
            }
            final StringBuilder e2 = new StringBuilder("a_varchar\ta_string\tc\tm\n");
            for (Object[] s2 : g2.values()) {
                e2.append(s2[0]).append('\t').append(s2[1]).append('\t').append(s2[2]).append('\t')
                        .append((Boolean) s2[4] ? Long.toString((Long) s2[3]) : "null").append('\n');
            }
            final StringBuilder e3 = new StringBuilder("a_int\tc\n");
            for (Map.Entry<Integer, Long> entry : g3.entrySet()) {
                final int k = entry.getKey();
                e3.append(k == Numbers.INT_NULL ? "null" : Integer.toString(k)).append('\t').append(entry.getValue()).append('\n');
            }
            final String e4 = "c\ts\tcd\tl\n" + q4Count + '\t' + (q4HasLong ? q4SumLong : "null") + '\t'
                    + q4DistinctVar.size() + '\t' + q4LastSym + '\n';

            final String[][] queries = {
                    {"SELECT a_long, a_int, count() c, sum(a_double) s, first(a_varchar) f, count_distinct(a_short) cd FROM all_types", e1.toString(), "num"},
                    {"SELECT a_varchar, a_string, count() c, max(a_long) m FROM all_types", e2.toString(), "exact"},
                    {"SELECT a_int, count() c FROM all_types WHERE a_boolean", e3.toString(), "exact"},
                    {"SELECT count() c, sum(a_long) s, count_distinct(a_varchar) cd, last(a_symbol) l FROM all_types", e4, "exact"}
            };
            for (String[] q : queries) {
                if ("num".equals(q[2])) {
                    assertBatchNumericUnordered(q[0], q[1]);
                } else {
                    assertBatchUnordered(q[0], q[1]);
                }
            }
            sqlExecutionContext.changePageFrameSizes(100, 1_000);
            try {
                for (String[] q : queries) {
                    if ("num".equals(q[2])) {
                        assertBatchNumericUnordered(q[0], q[1]);
                    } else {
                        assertBatchUnordered(q[0], q[1]);
                    }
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
            final HashMap<Long, long[]> groups = new HashMap<>();
            for (long x = 1; x <= 140_000; x++) {
                final long k;
                if (x <= 65536 && x % 16 == 0) {
                    k = Numbers.LONG_NULL;
                } else if (x <= 65536) {
                    k = (x % 16) * 1025L;
                } else if (x <= 81920 && x % 2048 == 2047) {
                    k = 4000L;
                } else if (x <= 81920) {
                    k = (x % 16) * 1025L;
                } else if (x % 17 == 0) {
                    k = Numbers.LONG_NULL;
                } else if (x < 96000) {
                    k = -(x % 379);
                } else {
                    k = x % 1900;
                }
                final long d = x % 3 == 0 ? 1_000_000_000L : (x % 3 == 1 ? -1_000_000_000L : x);
                final long n = x % 10;
                final long[] st = groups.get(k);
                if (st == null) {
                    groups.put(k, new long[]{d, x, x, 1L, n});
                } else {
                    st[0] += d;
                    st[2] = x;
                    st[3]++;
                    st[4] += n;
                }
            }
            final StringBuilder expected = new StringBuilder("k\ttotal\tfirst\tlast\tcount\tsum\n");
            for (Map.Entry<Long, long[]> e : groups.entrySet()) {
                final long k = e.getKey();
                final long[] st = e.getValue();
                expected.append(k == Numbers.LONG_NULL ? "null" : Long.toString(k)).append('\t')
                        .append(formatDouble((double) st[0])).append('\t')
                        .append(st[1]).append('\t').append(st[2]).append('\t')
                        .append(st[3]).append('\t').append(st[4]).append('\n');
            }
            TestUtils.assertContains(sql, explainBatch(compiler, context, sql), "Partial Group By");
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                assertAggregateParRowsWithinBudgets(factory, context, sortedRows(expected), 0, 0, 4L << 20);
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testAggregateParNumericSlotsKeepCollidingKeysDistinctAcrossExecutions() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE slot_keys AS (SELECT x id, x::DOUBLE d,"
                    + " CASE WHEN x % 19 = 0 THEN NULL ELSE (x % 16)::INT END k,"
                    + " CASE WHEN x % 23 = 0 THEN NULL WHEN x <= 8192 THEN (x % 32) * 1025 ELSE x % 1750 END l,"
                    + " timestamp_sequence(0, 1000) ts FROM long_sequence(16384)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            final HashMap<Integer, long[]> byK = new HashMap<>();
            final HashMap<Long, long[]> byL = new HashMap<>();
            for (int step = 1; step <= 16_385; step++) {
                final long x = step <= 16_384 ? step : 1;
                final int k = x % 19 == 0 ? Numbers.INT_NULL : (int) (x % 16);
                final long l = x % 23 == 0 ? Numbers.LONG_NULL : (x <= 8192 ? (x % 32) * 1025L : x % 1750);
                final long[] sk = byK.get(k);
                if (sk == null) {
                    byK.put(k, new long[]{x, 1L, x});
                } else {
                    sk[0] += x;
                    sk[1]++;
                }
                final long[] sl = byL.get(l);
                if (sl == null) {
                    byL.put(l, new long[]{x, 1L, x});
                } else {
                    sl[0] += x;
                    sl[1]++;
                }
            }
            final StringBuilder ekCount = new StringBuilder("k\tsum\tcount\n");
            final StringBuilder ekFirst = new StringBuilder("k\tsum\tfirst\n");
            for (Map.Entry<Integer, long[]> e : byK.entrySet()) {
                final String ks = e.getKey() == Numbers.INT_NULL ? "null" : Integer.toString(e.getKey());
                final long[] st = e.getValue();
                ekCount.append(ks).append('\t').append(formatDouble(st[0])).append('\t').append(st[1]).append('\n');
                ekFirst.append(ks).append('\t').append(formatDouble(st[0])).append('\t').append(st[2]).append('\n');
            }
            final StringBuilder elCount = new StringBuilder("l\tsum\tcount\n");
            final StringBuilder elFirst = new StringBuilder("l\tsum\tfirst\n");
            for (Map.Entry<Long, long[]> e : byL.entrySet()) {
                final String ls = e.getKey() == Numbers.LONG_NULL ? "null" : Long.toString(e.getKey());
                final long[] st = e.getValue();
                elCount.append(ls).append('\t').append(formatDouble(st[0])).append('\t').append(st[1]).append('\n');
                elFirst.append(ls).append('\t').append(formatDouble(st[0])).append('\t').append(st[2]).append('\n');
            }
            final String[][] cases = {
                    {"k, sum(d), count()", sortedRows(ekCount)},
                    {"l, sum(d), count()", sortedRows(elCount)},
                    {"k, sum(d), first(id)", sortedRows(ekFirst)},
                    {"l, sum(d), first(id)", sortedRows(elFirst)}
            };
            final QueryEngine previousEngine = context.getQueryEngine();
            try {
                for (String[] c : cases) {
                    final String sql = "SELECT " + c[0] + " FROM " + aggregateParStream(aggregateParUnion("slot_keys", 8192));
                    TestUtils.assertContains(explainBatch(compiler, context, sql), "Partial Group By");
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                        for (int i = 0; i < 2; i++) {
                            try (RecordCursor cursor = factory.getCursor(context)) {
                                final StringSink actual = new StringSink();
                                CursorPrinter.println(cursor, factory.getMetadata(), actual);
                                TestUtils.assertEquals(sql, c[1], sortedRows(actual));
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
            final HashMap<Integer, long[]> byK = new HashMap<>();
            final HashMap<Long, long[]> byL = new HashMap<>();
            for (long x = 1; x <= 6500; x++) {
                final int k = x % 7 == 0 ? Numbers.INT_NULL : (int) (x > 4500 ? x : (x % 2) * 257);
                final long l = x % 7 == 0 ? Numbers.LONG_NULL : (x > 4500 ? -x : (x % 2) * 4294967297L);
                final long[] sk = byK.get(k);
                if (sk == null) {
                    byK.put(k, new long[]{x, 1L, x, x});
                } else {
                    sk[0] += x;
                    sk[1]++;
                    sk[3] = x;
                }
                final long[] sl = byL.get(l);
                if (sl == null) {
                    byL.put(l, new long[]{x, 1L, x, x});
                } else {
                    sl[0] += x;
                    sl[1]++;
                    sl[3] = x;
                }
            }
            final StringBuilder ek = new StringBuilder("k\tsum\tcount\tmin\tmax\n");
            for (Map.Entry<Integer, long[]> e : byK.entrySet()) {
                final long[] st = e.getValue();
                ek.append(e.getKey() == Numbers.INT_NULL ? "null" : Integer.toString(e.getKey())).append('\t')
                        .append(formatDouble(st[0])).append('\t').append(st[1]).append('\t').append(st[2]).append('\t').append(st[3]).append('\n');
            }
            final StringBuilder el = new StringBuilder("l\tsum\tcount\tmin\tmax\n");
            for (Map.Entry<Long, long[]> e : byL.entrySet()) {
                final long[] st = e.getValue();
                el.append(e.getKey() == Numbers.LONG_NULL ? "null" : Long.toString(e.getKey())).append('\t')
                        .append(formatDouble(st[0])).append('\t').append(st[1]).append('\t').append(st[2]).append('\t').append(st[3]).append('\n');
            }
            final String[][] cases = {{"k", sortedRows(ek)}, {"l", sortedRows(el)}};
            try (SqlExecutionContextImpl serial = aggregateParSerialContext(engine, context)) {
                serial.setQueryEngine(QueryEngine.BATCH);
                for (String[] c : cases) {
                    final String sql = "SELECT " + c[0] + ", sum(d), count(), min(id), max(id) FROM repeated_keys";
                    try (RecordCursorFactory factory = compiler.compile(sql, serial).getRecordCursorFactory()) {
                        String firstRun = null;
                        for (int i = 0; i < 2; i++) {
                            try (RecordCursor cursor = factory.getCursor(serial)) {
                                final StringSink actual = new StringSink();
                                CursorPrinter.println(cursor, factory.getMetadata(), actual);
                                TestUtils.assertEquals(sql, c[1], sortedRows(actual));
                                if (firstRun == null) {
                                    firstRun = actual.toString();
                                } else {
                                    TestUtils.assertEquals(sql, firstRun, actual);
                                }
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
            final TableData orders = TableData.read(engine, "orders");
            final TreeMap<String, Double> totals = new TreeMap<>();
            final int cCat = orders.col("category");
            final int cAmt = orders.col("amount");
            for (int r = 0; r < orders.rowCount; r++) {
                totals.merge(orders.printed[r][cCat], orders.getDouble(r, cAmt), Double::sum);
            }
            final StringBuilder expected = new StringBuilder("category\tc\tc2\n");
            for (Map.Entry<String, Double> e : totals.entrySet()) {
                final double tot = e.getValue();
                int le = 0;
                int lt = 0;
                for (int x = 1; x <= 20; x++) {
                    final double m = x * 2_000.0;
                    if (m <= tot) {
                        le++;
                    }
                    if (m < tot) {
                        lt++;
                    }
                }
                expected.append(e.getKey()).append('\t').append(le).append('\t').append(lt).append('\n');
            }
            final String sql = "SELECT o.category, l.c, r.c c2 FROM ("
                    + "SELECT category, sum(amount) total FROM orders WHERE category ~ $1 AND (amount * $2)::DECIMAL(6, 0) >= 0::DECIMAL(6, 0) GROUP BY category"
                    + ") o JOIN LATERAL (SELECT count() c FROM rates WHERE min_amount <= o.total) l ON true"
                    + " JOIN LATERAL (SELECT count() c FROM rates WHERE min_amount < o.total) r ON true ORDER BY o.category";
            bindVariableService.clear();
            bindVariableService.setStr(0, "(");
            bindVariableService.setLong(1, 1);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                // the producer fails to open, then to compute; no reader gets a row, and the factory works again
                bindVariableService.setStr(0, "(");
                TestUtils.assertContains(failureOf(factory, true), "Unclosed group");
                bindVariableService.setStr(0, ".");
                bindVariableService.setLong(1, 1_000_000);
                TestUtils.assertContains(failureOf(factory, true), "inconvertible value");
                bindVariableService.setLong(1, 1);
                assertFactory(expected, factory);
                execute("INSERT INTO orders VALUES ('d', 1000.0, '2024-02-01')");
                expected.append("d\t0\t0\n");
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
            final long[][] catReg = new long[64][5];
            final long[] mod3 = new long[3];
            long grandTotal = 0;
            final long baseTs = parseMicros("2024-01-01");
            final StringBuilder expTs = new StringBuilder("ts\ttotal\tc\tc2\n");
            for (int x = 1; x <= 5_000; x++) {
                final int amt = x % 100;
                catReg[x % 64][x % 5] += amt;
                mod3[amt % 3] += amt;
                grandTotal += amt;
                expTs.append(formatTimestamp(baseTs + (x - 1L) * 60_000_000L)).append('\t').append(amt).append("\t0\t0\n");
            }
            final StringBuilder expCatReg = new StringBuilder("category\tregion\ttotal\tc\tc2\n");
            for (int c = 0; c < 64; c++) {
                for (int r = 0; r < 5; r++) {
                    final long tot = catReg[c][r];
                    int le = 0;
                    int lt = 0;
                    for (int i = 1; i <= 20; i++) {
                        final long m = i * 5_000L;
                        if (m <= tot) {
                            le++;
                        }
                        if (m < tot) {
                            lt++;
                        }
                    }
                    expCatReg.append(c).append('\t').append(r).append('\t').append(tot).append('\t').append(le).append('\t').append(lt).append('\n');
                }
            }
            int gLe = 0;
            int gLt = 0;
            for (int i = 1; i <= 20; i++) {
                final long m = i * 5_000L;
                if (m <= grandTotal) {
                    gLe++;
                }
                if (m < grandTotal) {
                    gLt++;
                }
            }
            final String expGrand = "total\tc\tc2\n" + grandTotal + '\t' + gLe + '\t' + gLt + '\n';
            final StringBuilder expMod3 = new StringBuilder("k\ttotal\tc\tc2\n");
            for (int k = 0; k < 3; k++) {
                final double tot = (double) mod3[k];
                int le = 0;
                int lt = 0;
                for (int i = 1; i <= 20; i++) {
                    final double m = i * 5_000.0;
                    if (m <= tot) {
                        le++;
                    }
                    if (m < tot) {
                        lt++;
                    }
                }
                expMod3.append(k).append('\t').append(formatDouble(tot)).append('\t').append(le).append('\t').append(lt).append('\n');
            }
            expMod3.append("7\t").append(formatDouble(1e9)).append("\t20\t20\n");
            final String[] expectedByMaster = {expCatReg.toString(), expGrand, expMod3.toString(), expTs.toString()};
            final String[] masters = sharedAggregateMasters();
            final StringSink actual = new StringSink();
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                for (int m = 0; m < masters.length; m++) {
                    final String master = masters[m];
                    final String sql = "SELECT o.*, l.c, r.c c2 FROM (" + String.format(master, "test_latched_counter()") + ")" + SHARED_AGGREGATE_READERS;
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
                                TestUtils.assertCursor(expectedByMaster[m], cursor, factory.getMetadata(), true, new StringSink());
                            }
                            Assert.assertEquals(sql, execution * 5_000, TestLatchedCounterFunctionFactory.getCount());
                        }
                    }
                }
            } finally {
                context.setQueryEngine(previousEngine);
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
            final TableData orders = TableData.read(engine, "orders");
            final int cCat = orders.col("category");
            final int cReg = orders.col("region");
            final int cAmt = orders.col("amount");
            final int cTs = orders.col("ts");
            final TreeMap<String, Long> catReg = new TreeMap<>();
            final long[] mod3 = new long[3];
            long grandTotal = 0;
            final StringBuilder expTs = new StringBuilder("ts\ttotal\tc\tc2\n");
            for (int r = 0; r < orders.rowCount; r++) {
                final long amt = (long) orders.getDouble(r, cAmt);
                catReg.merge(orders.printed[r][cCat] + "\t" + orders.printed[r][cReg], amt, Long::sum);
                mod3[(int) (amt % 3)] += amt;
                grandTotal += amt;
                expTs.append(orders.printed[r][cTs]).append('\t').append(formatDouble((double) amt)).append("\t0\t0\n");
            }
            final StringBuilder expCatReg = new StringBuilder("category\tregion\ttotal\tc\tc2\n");
            for (Map.Entry<String, Long> e : catReg.entrySet()) {
                final long tot = e.getValue();
                int le = 0;
                int lt = 0;
                for (int i = 1; i <= 20; i++) {
                    final long m = i * 5_000L;
                    if (m <= tot) {
                        le++;
                    }
                    if (m < tot) {
                        lt++;
                    }
                }
                expCatReg.append(e.getKey()).append('\t').append(formatDouble((double) tot)).append('\t').append(le).append('\t').append(lt).append('\n');
            }
            int gLe = 0;
            int gLt = 0;
            for (int i = 1; i <= 20; i++) {
                final long m = i * 5_000L;
                if (m <= grandTotal) {
                    gLe++;
                }
                if (m < grandTotal) {
                    gLt++;
                }
            }
            final String expGrand = "total\tc\tc2\n" + formatDouble((double) grandTotal) + '\t' + gLe + '\t' + gLt + '\n';
            final StringBuilder expMod3 = new StringBuilder("k\ttotal\tc\tc2\n");
            for (int k = 0; k < 3; k++) {
                final long tot = mod3[k];
                int le = 0;
                int lt = 0;
                for (int i = 1; i <= 20; i++) {
                    final long m = i * 5_000L;
                    if (m <= tot) {
                        le++;
                    }
                    if (m < tot) {
                        lt++;
                    }
                }
                expMod3.append(k).append('\t').append(formatDouble((double) tot)).append('\t').append(le).append('\t').append(lt).append('\n');
            }
            expMod3.append("7\t").append(formatDouble(1e9)).append("\t20\t20\n");
            final String[] expectedByMaster = {expCatReg.toString(), expGrand, expMod3.toString(), expTs.toString()};
            final String[] masters = sharedAggregateMasters();
            final StringSink actual = new StringSink();
            for (int m = 0; m < masters.length; m++) {
                final String expected = expectedByMaster[m];
                final String sql = "SELECT o.*, l.c, r.c c2 FROM (" + String.format(masters[m], "test_latched_counter()") + ")" + SHARED_AGGREGATE_READERS;
                final int secondNl = expected.indexOf('\n', expected.indexOf('\n') + 1);
                final String expectedLimit1 = expected.substring(0, secondNl + 1);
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
                    TestUtils.assertEquals(sql + " LIMIT 1", expectedLimit1, actual);
                    Assert.assertEquals(sql, 5_000, TestLatchedCounterFunctionFactory.getCount());
                    final String plan = explain(sql);
                    Assert.assertEquals(plan, 1, occurrences(plan, "Shared Result #1"));
                    Assert.assertEquals(plan, 2, occurrences(plan, "Shared Read #1"));
                    Assert.assertEquals(plan, 1, occurrences(plan, "| orders"));
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
                final String timestamp = m == 3 ? "ts" : null;
                assertBatch(sql, expected, timestamp);
                assertBatch(sql + " LIMIT 1", expectedLimit1, timestamp);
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
            final int[] leftKs = {-1, 3, -2, 3, 128, 130, -3};
            final String binHex = "00000000 01 02 03 ff";
            final String[] builds = {"r", "(select id,v||'!' v,a,b,late from r limit 130)"};
            for (int bi = 0; bi < builds.length; bi++) {
                final boolean bang = bi == 1;
                final StringBuilder expected = new StringBuilder("k\tid\tv\ta\tb\tlate\n");
                final BitSet matched = new BitSet(131);
                for (int lk : leftKs) {
                    if (lk >= 1 && lk <= 130) {
                        matched.set(lk);
                        final String v = lk <= 128 ? ("载荷" + lk + (bang ? "!" : "")) : (lk == 129 ? (bang ? "!" : "") : ("hot" + (bang ? "!" : "")));
                        final String a = lk == 129 ? "null" : ("[" + lk + ".0]");
                        final String b = lk <= 128 ? binHex : "";
                        final String late = lk <= 128 ? "" : (lk == 129 ? "last cold" : "hot");
                        expected.append(lk).append('\t').append(lk).append('\t').append(v).append('\t').append(a).append('\t').append(b).append('\t').append(late).append('\n');
                    } else {
                        expected.append(lk).append("\tnull\t\tnull\t\t\n");
                    }
                }
                for (int id = 1; id <= 130; id++) {
                    if (!matched.get(id)) {
                        final String v = id <= 128 ? ("载荷" + id + (bang ? "!" : "")) : (id == 129 ? (bang ? "!" : "") : ("hot" + (bang ? "!" : "")));
                        final String a = id == 129 ? "null" : ("[" + id + ".0]");
                        final String b = id <= 128 ? binHex : "";
                        final String late = id <= 128 ? "" : (id == 129 ? "last cold" : "hot");
                        expected.append("null\t").append(id).append('\t').append(v).append('\t').append(a).append('\t').append(b).append('\t').append(late).append('\n');
                    }
                }
                final String sql = "select l.k,d.id,d.v,d.a,d.b,d.late from l full join " + builds[bi] + " d on d.id>=l.k and d.id<l.k+1";
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try {
                    final StringSink plan = new StringSink();
                    TestUtils.printSql(compiler, context, "explain " + sql, plan);
                    Assert.assertTrue(plan.toString(), plan.toString().lines().anyMatch(line -> line.contains("Join") && line.endsWith("4 |")));
                    try (RecordCursorFactory batch = compiler.compile(sql, context).getRecordCursorFactory()) {
                        TestUtils.assertEquals(sql, expected, printFactoryRows(batch, context));
                    }
                } finally {
                    context.setQueryEngine(previousEngine);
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
            // comparison.
            final String sql = "SELECT date_trunc('microsecond', ts) a, date_trunc('nanosecond', tn) n, replace(s, '', r) c, "
                    + "replace(v, '', w) d, replace(k, '', r) e, not(i > 1) f, b AND true g, b OR false h FROM ra";
            assertBatch(sql, """
                    a\tn\tc\td\te\tf\tg\th
                    2024-01-01T00:00:00.123456Z\t2024-01-01T00:00:00.123456789Z\tab\tcd\tx\ttrue\ttrue\ttrue
                    \t\t\t\t\tfalse\tfalse\tfalse
                    1969-12-31T23:59:59.999999Z\t1969-12-31T23:59:59.999999999Z\t\t\ty\ttrue\ttrue\ttrue
                    """, null);
            assertBatch("SELECT e, count() FROM (" + sql + ") ORDER BY e", """
                    e\tcount
                    \t1
                    x\t1
                    y\t1
                    """, null);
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
            final TreeMap<long[], long[]> groupsMap = new TreeMap<>((a, b) -> {
                final int cmp = Long.compare(a[0], b[0]);
                return cmp != 0 ? cmp : Integer.compare((int) a[1], (int) b[1]);
            });
            for (long x = 1; x <= 19_013; x++) {
                final int k;
                if (x % 97 == 0) {
                    k = Numbers.INT_NULL;
                } else if (x >= 4800 && x <= 8200) {
                    k = (int) (x * 257);
                } else if (x % 7 == 0) {
                    k = (int) -(x % 31);
                } else {
                    k = (int) ((x % 13) * 65536 + x % 3);
                }
                final long b;
                if (x <= 3400) {
                    b = Numbers.LONG_NULL;
                } else if (x <= 13000) {
                    b = ((x - 3401) / 563 - 3) * 1_000_000L;
                } else {
                    b = (x % 5 - 3) * 1_000_000L;
                }
                final long[] key = {b, k};
                final long[] st = groupsMap.get(key);
                if (st == null) {
                    groupsMap.put(key, new long[]{x, x, 1L});
                } else {
                    st[0] += x;
                    st[1] = x;
                    st[2]++;
                }
            }
            try (SqlExecutionContextImpl serial = aggregateParSerialContext(engine, context)) {
                for (String type : new String[]{"TIMESTAMP", "TIMESTAMP_NS"}) {
                    final boolean isNs = "TIMESTAMP_NS".equals(type);
                    final StringBuilder expected = new StringBuilder("k\tb\tsum\tmax\tcount\n");
                    for (Map.Entry<long[], long[]> e : groupsMap.entrySet()) {
                        final long b = e.getKey()[0];
                        final int k = (int) e.getKey()[1];
                        final long[] st = e.getValue();
                        final String bStr = b == Numbers.LONG_NULL ? "" : (isNs ? formatTimestampNs(b * 1_000L) : formatTimestamp(b));
                        expected.append(k == Numbers.INT_NULL ? "null" : Integer.toString(k)).append('\t')
                                .append(bStr).append('\t').append(st[0]).append('\t').append(st[1]).append('\t').append(st[2]).append('\n');
                    }
                    final String groups = " b,sum(id),max(id),count() FROM keyed_bucket_runs GROUP BY k,b ORDER BY b,k";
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
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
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
                    // BATCH publishes the completed ranges before this failure.
                    assertTimestampArgumentRows(failing, "improving_bad", absent, 3, 5);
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
                assertTimestampArgumentRows(singleFails, "single_bad", absent, 3, 5);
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
            final TreeMap<Long, long[]> buckets = new TreeMap<>();
            for (long x = 1; x <= 17_924; x++) {
                final long b;
                if (x <= 2050 || x % 97 == 0) {
                    b = Numbers.LONG_NULL;
                } else if (x <= 8704) {
                    b = ((x - 2051) / 17 - 2) * 1_000_000L;
                } else if (x <= 12544) {
                    b = (x * 7919 % 5003) * 1_000_000L;
                } else {
                    b = (x % 37) * 1_000_000L;
                }
                final long[] st = buckets.get(b);
                if (st == null) {
                    buckets.put(b, new long[]{x, x, 1L});
                } else {
                    st[0] += x;
                    st[1] = x;
                    st[2]++;
                }
            }
            try (SqlExecutionContextImpl serial = aggregateParSerialContext(engine, context)) {
                for (String type : new String[]{"TIMESTAMP", "TIMESTAMP_NS"}) {
                    final boolean isNs = "TIMESTAMP_NS".equals(type);
                    final StringBuilder expected = new StringBuilder("b\tsum\tmax\tcount\n");
                    for (Map.Entry<Long, long[]> e : buckets.entrySet()) {
                        final long b = e.getKey();
                        final long[] st = e.getValue();
                        final String bStr = b == Numbers.LONG_NULL ? "" : (isNs ? formatTimestampNs(b * 1_000L) : formatTimestamp(b));
                        expected.append(bStr).append('\t').append(st[0]).append('\t').append(st[1]).append('\t').append(st[2]).append('\n');
                    }
                    final String suffix = " b, sum(id), max(id), count() FROM bucket_runs GROUP BY b ORDER BY b";
                    final String sql = "SELECT timestamp_floor_utc('1s', stamp::" + type + ", null, '00:00', null)" + suffix;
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
            assertBatchFails("SELECT * FROM " + failing, error);
            assertBatchFails("SELECT r.k, f.k FROM r LEFT JOIN " + failing + " f ON f.lk = r.lk AND r.k > 10", error);
            // a keyed LEFT or RIGHT step whose ON residual is constant false opens nothing of the input it NULL-extends,
            // as the first step and over a join
            final String nulls = "1\tnull\n2\tnull\n3\tnull\n4\tnull\n5\tnull\n";
            final String[][] queries = {
                    {"SELECT r.k, f.k FROM r LEFT JOIN " + failing + " f ON f.lk = r.lk AND 1 = 2", "k\tk1\n" + nulls, "l\nr"},
                    {"SELECT r.k, f.k FROM " + failing + " f RIGHT JOIN r ON f.lk = r.lk AND 1 = 2 ORDER BY r.k", "k\tk1\n" + nulls, "l\nr"},
                    {"SELECT r.k, m.w, f.k FROM r JOIN m ON (k) LEFT JOIN " + failing + " f ON f.lk = r.lk AND 1 = 2 ORDER BY r.k",
                            "k\tw\tk1\n1\t10\tnull\n3\t30\tnull\n5\t50\tnull\n", "l\nm\nr"},
                    {"SELECT r.k, f.k FROM " + failing + " f JOIN m ON (k) RIGHT JOIN r ON f.lk = r.lk AND 1 = 2 ORDER BY r.k", "k\tk1\n" + nulls, "l\nm\nr"}
            };
            for (String[] query : queries) {
                assertBatch(query[0], query[1], null);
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
                context.setQueryEngine(QueryEngine.BATCH);
                for (String[] query : queries) {
                    isDenied[0] = false;
                    authorized.clear();
                    try (RecordCursorFactory factory = engine.select(query[0], context)) {
                        factory.getCursor(context).close();
                        TestUtils.assertEquals(query[0], query[2], distinctLines(authorized));
                        isDenied[0] = true;
                        final CairoException denied = Assert.assertThrows(query[0], CairoException.class, () -> factory.getCursor(context).close());
                        TestUtils.assertContains(denied.getFlyweightMessage(), "permission denied");
                    }
                }
            }
        });
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE pl AS (SELECT (x + 8)::INT k, x lk, timestamp_sequence('2024-01-01T20:00', 600_000) ts FROM long_sequence(20_000)) "
                    + "TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE pr AS (SELECT x::INT k, x lk, timestamp_sequence('2024-01-01T20:00', 6_000_000) ts FROM long_sequence(3_000)) "
                    + "TIMESTAMP(ts) PARTITION BY HOUR", context);
            final String failing = "(SELECT * FROM pl WHERE lk > (SELECT x FROM long_sequence(2)))";
            final String countExpected = "count\tcount1\tsum\n3000\t0\t4501500\n";
            assertParallelBatchOrdered(compiler, context,
                    "SELECT count(), count(f.k), sum(r.k) FROM pr r LEFT JOIN " + failing + " f ON f.lk = r.lk AND 1 = 2",
                    countExpected);
            assertParallelBatchOrdered(compiler, context,
                    "SELECT count(), count(f.k), sum(r.k) FROM " + failing + " f RIGHT JOIN pr r ON f.lk = r.lk AND 1 = 2",
                    countExpected);
            final StringBuilder tailExpected = new StringBuilder("k\tk1\n");
            for (int k = 2_991; k <= 3_000; k++) {
                tailExpected.append(k).append("\tnull\n");
            }
            assertParallelBatchUnordered(compiler, context,
                    "SELECT r.k, f.k FROM pr r LEFT JOIN " + failing + " f ON f.lk = r.lk AND 1 = 2 WHERE r.k > 2_990",
                    tailExpected);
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
            final long t0 = parseMicros("2024-01-01T00:00:00.000000Z");
            final long exCol = parseMicros("2024-01-01T02:30:00.000000Z");
            final long[] lTs = new long[150];
            final int[] lSym = new int[150];
            for (int i = 0; i < 150; i++) {
                lTs[i] = t0 + i * 900_000_000L;
                lSym[i] = (i + 1) % 3;
            }
            final long[] rTs = new long[200];
            final int[] rSym = new int[200];
            for (int i = 0; i < 200; i++) {
                rTs[i] = t0 + i * 600_000_000L;
                rSym[i] = (i + 1) % 3;
            }
            final BindVariableService bindings = context.getBindVariableService();
            for (int qIdx = 0; qIdx < queries.length; qIdx++) {
                final String[] query = queries[qIdx];
                for (int eIdx = 0; eIdx < exclusions.length; eIdx++) {
                    final String[] exclusion = exclusions[eIdx];
                    final String bindSql = String.format(query[1], String.format(predicate, query[0], String.format(exclusion[0], query[0]),
                            ":lo::TIMESTAMP", ":hi::TIMESTAMP"));
                    // each factory evaluates the intervals of the values bound as it opens
                    bindings.clear();
                    bindings.setStr("x", exclusion[1]);
                    bindings.setStr("lo", intervals[0][0]);
                    bindings.setStr("hi", intervals[0][1]);
                    final QueryEngine previousEngine = context.getQueryEngine();
                    try {
                        context.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursorFactory batch = compiler.compile(bindSql, context).getRecordCursorFactory()) {
                            for (String[] interval : intervals) {
                                final long lo = parseMicros(interval[0]);
                                final long hi = parseMicros(interval[1]);
                                for (int i = 1; i < exclusion.length; i += 2) {
                                    final long exVal;
                                    if (eIdx == 0) {
                                        exVal = exclusion[i] == null ? Numbers.LONG_NULL : parseMicros(exclusion[i]);
                                    } else if (eIdx == 1) {
                                        exVal = Byte.parseByte(exclusion[i]);
                                    } else {
                                        exVal = exCol;
                                    }
                                    final StringBuilder expected = new StringBuilder();
                                    switch (qIdx) {
                                        case 0 -> {
                                            expected.append("ts\tlk\n");
                                            for (int li = 0; li < lTs.length; li++) {
                                                if (lTs[li] != exVal && lTs[li] >= lo && lTs[li] < hi) {
                                                    expected.append(formatTimestamp(lTs[li])).append('\t').append(li + 1).append('\n');
                                                }
                                            }
                                        }
                                        case 1 -> {
                                            expected.append("ts\tk\n");
                                            for (int li = 0; li < lTs.length; li++) {
                                                if (lTs[li] != exVal && lTs[li] >= lo && lTs[li] < hi) {
                                                    final String tsStr = formatTimestamp(lTs[li]);
                                                    for (int ri = 0; ri < rTs.length; ri++) {
                                                        if (rSym[ri] == lSym[li]) {
                                                            expected.append(tsStr).append('\t').append(ri + 1).append('\n');
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                        case 2 -> {
                                            expected.append("k\tts\tavg\tcount\tcount1\n");
                                            for (int ri = 0; ri < rTs.length; ri++) {
                                                for (int li = 0; li < lTs.length; li++) {
                                                    if (lSym[li] == rSym[ri] && lTs[li] != exVal && lTs[li] >= lo && lTs[li] < hi) {
                                                        expected.append(ri + 1).append('\t').append(formatTimestamp(lTs[li])).append('\t')
                                                                .append(formatDouble(li + 1)).append("\t1\t1\n");
                                                    }
                                                }
                                            }
                                        }
                                        case 3 -> {
                                            expected.append("ts\tk\n");
                                            for (int li = 0; li < lTs.length; li++) {
                                                if (lTs[li] != exVal && lTs[li] >= lo && lTs[li] < hi) {
                                                    int match = -1;
                                                    for (int ri = 0; ri < rTs.length && rTs[ri] <= lTs[li]; ri++) {
                                                        if (rSym[ri] == lSym[li]) {
                                                            match = ri + 1;
                                                        }
                                                    }
                                                    expected.append(formatTimestamp(lTs[li])).append('\t')
                                                            .append(match < 0 ? "null" : Integer.toString(match)).append('\n');
                                                }
                                            }
                                        }
                                        case 4 -> {
                                            expected.append("ts\tk\n");
                                            for (int li = 0; li < lTs.length; li++) {
                                                if (lTs[li] != exVal && lTs[li] >= lo && lTs[li] < hi) {
                                                    final String tsStr = formatTimestamp(lTs[li]);
                                                    expected.append(tsStr).append("\t1\n").append(tsStr).append("\t2\n");
                                                }
                                            }
                                        }
                                        case 5 -> {
                                            expected.append("offset\tcount\tsum\n");
                                            final long[] offsets = {0L, 1_800_000_000L, 3_600_000_000L};
                                            for (long off : offsets) {
                                                long sum = 0;
                                                boolean hasMatch = false;
                                                for (int li = 0; li < lTs.length; li++) {
                                                    final long target = lTs[li] + off;
                                                    int match = -1;
                                                    for (int ri = 3; ri < rTs.length && rTs[ri] <= target; ri++) {
                                                        if (rSym[ri] == lSym[li] && rTs[ri] != exVal && rTs[ri] >= lo && rTs[ri] < hi) {
                                                            match = ri + 1;
                                                        }
                                                    }
                                                    if (match >= 0) {
                                                        sum += match;
                                                        hasMatch = true;
                                                    }
                                                }
                                                expected.append(off).append('\t').append(lTs.length).append('\t')
                                                        .append(hasMatch ? Long.toString(sum) : "null").append('\n');
                                            }
                                        }
                                        default -> throw new AssertionError();
                                    }
                                    final String literalSql = String.format(query[1], String.format(predicate, query[0],
                                            String.format(exclusion[i + 1], query[0]), "'" + interval[0] + "'::TIMESTAMP", "'" + interval[1] + "'::TIMESTAMP"));
                                    final String actualLiteral = printRows(compiler, context, literalSql, QueryEngine.BATCH);
                                    if (hasMatchOrder(literalSql)) {
                                        TestUtils.assertEquals(literalSql, expected, actualLiteral);
                                    } else {
                                        TestUtils.assertEquals(literalSql, sortedRows(expected), sortedRows(actualLiteral));
                                    }
                                    bindings.clear();
                                    bindings.setStr("x", exclusion[i]);
                                    bindings.setStr("lo", interval[0]);
                                    bindings.setStr("hi", interval[1]);
                                    final String actualBind = printFactoryRows(batch, context);
                                    if (hasMatchOrder(bindSql)) {
                                        TestUtils.assertEquals(bindSql, expected, actualBind);
                                    } else {
                                        TestUtils.assertEquals(bindSql, sortedRows(expected), sortedRows(actualBind));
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
                final StringBuilder ksv = new StringBuilder("k\ts\tv\n");
                final StringBuilder kvs = new StringBuilder("k\tv\ts\n");
                for (int x = 2; x <= 40_000; x += 2) {
                    final String k = "k" + (x % 4);
                    ksv.append(k).append('\t').append(x).append('\t').append(x).append('\n');
                    kvs.append(k).append('\t').append(x).append('\t').append(x).append('\n');
                }
                final StringBuilder topDesc = new StringBuilder("v\n");
                for (int i = 0; i < 2100; i++) {
                    topDesc.append(40_000 - 2 * i).append('\n');
                }
                assertParallelBatchOrdered(compiler, context, "SELECT k, s, v" + from, ksv);
                assertParallelBatchOrdered(compiler, context, "SELECT v" + from + " ORDER BY v DESC LIMIT 2100", topDesc);
                assertParallelBatchOrdered(compiler, context, "SELECT k, v, s" + from + " AND v < 32000 LATEST ON ts PARTITION BY k",
                        "k\tv\ts\nk2\t31998\t31998\nk0\t31996\t31996\n");
                engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
                assertParallelBatchOrdered(compiler, context, "SELECT k, v, s" + from, kvs);
                assertParallelBatchOrdered(compiler, context, "SELECT k, v, s" + from + " AND v < 2000 LATEST ON ts PARTITION BY k",
                        "k\tv\ts\nk2\t1998\t1998\nk0\t1996\t1996\n");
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
            final TableData tData = TableData.read(engine, "t");
            // CASE x%8 WHEN 0 THEN NULL WHEN 1 THEN 'B' ELSE 'A' END produces CHAR (NUL for NULL),
            // which putSym(char) stores as the 1-char symbol U+0000 rather than SQL NULL, so WHERE k IN ('A','B',null) excludes it.
            final IntList matched = new IntList(tData.rowCount);
            for (int r = 0; r < tData.rowCount; r++) {
                if (tData.isNull[r][1] || "A".equals(tData.printed[r][1]) || "B".equals(tData.printed[r][1])) {
                    matched.add(r);
                }
            }
            final String header = "ts\tk\tv\td\ts\tvc\tbin\ta\n";
            final String[] endings = {" ORDER BY ts", " ORDER BY ts DESC LIMIT 2070", " AND v<2001 LATEST ON ts PARTITION BY k ORDER BY ts"};
            for (int ei = 0; ei < endings.length; ei++) {
                final StringBuilder expected = new StringBuilder(header);
                if (ei == 0) {
                    for (int i = 0, n = matched.size(); i < n; i++) {
                        expected.append(tData.printRow(matched.getQuick(i))).append('\n');
                    }
                } else if (ei == 1) {
                    for (int i = matched.size() - 1; i >= matched.size() - 2070; i--) {
                        expected.append(tData.printRow(matched.getQuick(i))).append('\n');
                    }
                } else {
                    final Map<Object, Integer> latest = new HashMap<>();
                    for (int i = 0, n = matched.size(); i < n; i++) {
                        final int r = matched.getQuick(i);
                        if (tData.getLong(r, 2) < 2001) {
                            latest.put(tData.joinKey(r, 1), r);
                        }
                    }
                    final List<Integer> winners = new ArrayList<>(latest.values());
                    Collections.sort(winners);
                    for (int r : winners) {
                        expected.append(tData.printRow(r)).append('\n');
                    }
                }
                final String sql = "SELECT ts,k,v,d,s,vc,bin,a FROM t WHERE k IN ('A','B',null)" + endings[ei];
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql)) {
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
            final String[] queries = {
                    "SELECT m.id, q.id FROM m ASOF JOIN q ON (vk)",
                    "SELECT id, vk FROM m UNION ALL SELECT id, vk FROM q"
            };
            for (int qi = 0; qi < queries.length; qi++) {
                final String sql = queries[qi];
                final String expected;
                if (qi == 0) {
                    expected = segmentFrameLookupAsofExpected(1, 100_000);
                } else {
                    final String[] vks = new String[5_000];
                    for (int k = 0; k < 5_000; k++) {
                        vks[k] = rpad(Integer.toString(k), 64, 'k');
                    }
                    final StringBuilder sb = new StringBuilder(1_100_000 * 74);
                    sb.append("id\tvk\n");
                    for (int i = 1; i <= 100_000; i++) {
                        sb.append(i).append('\t').append(vks[(int) ((i * 7L) % 5_000L)]).append('\n');
                    }
                    for (int j = 1; j <= 1_000_000; j++) {
                        sb.append(j).append('\t').append(vks[j % 5_000]).append('\n');
                    }
                    expected = sb.toString();
                }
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
            for (int si = 0; si < SEGMENT_FRAME_LOOKUP_SHAPES.length; si++) {
                final String sql = SEGMENT_FRAME_LOOKUP_SHAPES[si][0];
                final String expected = si == 0
                        ? segmentFrameLookupAsofExpected(1, 100_000)
                        : segmentFrameLookupHorizonExpected(new long[]{-1_000_000L, 0L});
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
            final String expected = segmentFrameLookupAsofExpected(17_996, 21_595);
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
            final String[] queries = {
                    "SELECT m.id, s.id, s.v FROM m ASOF JOIN s ON (k)",
                    "SELECT m.id, s.id, s.v FROM m LT JOIN s",
                    "SELECT m.id, h.offset, s.v FROM m HORIZON JOIN s ON (k) LIST (0s, 5s) AS h",
                    "SELECT m.id, sum(s.v) v, count() c FROM m WINDOW JOIN s ON (k) RANGE BETWEEN 30 seconds PRECEDING AND 30 seconds FOLLOWING EXCLUDE PREVAILING"
            };
            for (int qi = 0; qi < queries.length; qi++) {
                final String sql = queries[qi];
                final StringBuilder expected = new StringBuilder();
                switch (qi) {
                    case 0 -> {
                        expected.append("id\tid1\tv\n");
                        for (int x = 1; x <= 21_600; x++) {
                            final int k = x % 7;
                            final int yMax = Math.min(14_400, 1 + (2 * (x - 1)) / 3);
                            final int y = yMax - ((yMax % 7 - k + 7) % 7);
                            expected.append(x).append('\t');
                            if (y >= 1) {
                                expected.append(y).append('\t').append(3L * y).append('\n');
                            } else {
                                expected.append("null\tnull\n");
                            }
                        }
                    }
                    case 1 -> {
                        expected.append("id\tid1\tv\n");
                        for (int x = 1; x <= 21_600; x++) {
                            expected.append(x).append('\t');
                            if (x == 1) {
                                expected.append("null\tnull\n");
                            } else {
                                final int y = Math.min(14_400, 1 + (2 * (x - 1) - 1) / 3);
                                expected.append(y).append('\t').append(3L * y).append('\n');
                            }
                        }
                    }
                    case 2 -> {
                        expected.append("id\toffset\tv\n");
                        final int[] offSecs = {0, 5};
                        for (int x = 1; x <= 21_600; x++) {
                            final int k = x % 7;
                            for (int offSec : offSecs) {
                                final int targetSec = 2 * (x - 1) + offSec;
                                final int yMax = Math.min(14_400, 1 + targetSec / 3);
                                final int y = yMax - ((yMax % 7 - k + 7) % 7);
                                expected.append(x).append('\t').append(offSec * 1_000_000L).append('\t')
                                        .append(y >= 1 ? Long.toString(3L * y) : "null").append('\n');
                            }
                        }
                    }
                    case 3 -> {
                        expected.append("id\tv\tc\n");
                        for (int x = 1; x <= 21_600; x++) {
                            final int k = x % 7;
                            final int mSec = 2 * (x - 1);
                            final int loSec = mSec - 30;
                            final int hiSec = mSec + 30;
                            final int yMin = loSec <= 0 ? 1 : 1 + (loSec + 2) / 3;
                            final int yMax = Math.min(14_400, 1 + hiSec / 3);
                            long sum = 0;
                            int cnt = 0;
                            int y = yMin + ((k - yMin % 7 + 7) % 7);
                            for (; y <= yMax; y += 7) {
                                sum += 3L * y;
                                cnt++;
                            }
                            expected.append(x).append('\t').append(cnt == 0 ? "null" : Long.toString(sum)).append('\t').append(cnt).append('\n');
                        }
                    }
                    default -> throw new AssertionError();
                }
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
            final String expected = segmentFrameLookupAsofExpected(3_596, 100_000);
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
                        final StringBuilder expected = new StringBuilder("v\tv1\n");
                        if (shape < 3) {
                            for (int k = 0; k < n; k++) {
                                expected.append(k / 2 + 1).append('\t').append(k % 2 + 1).append('\n');
                            }
                        } else {
                            int emitted = 0;
                            for (int a = 2; emitted < n; a++) {
                                expected.append(a).append("\t1\n");
                                emitted++;
                                if (a >= 3 && emitted < n) {
                                    expected.append(a).append("\t2\n");
                                    emitted++;
                                }
                            }
                        }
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
                assertBatch(query[0], query[1], null);
            }
            final String rows = "SELECT r.k, l.k FROM r LEFT JOIN (l WHERE " + cast + ") l ON " + onFalse;
            final String rowsExpected = "k\tk1\n1\tnull\n2\tnull\n3\tnull\n4\tnull\n5\tnull\n";
            assertBatch(rows, rowsExpected, null);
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
                    assertParallelBatchOrdered(compiler, context, query[0], query[1]);
                }
                assertParallelBatchUnordered(compiler, context, rows, rowsExpected);
            } finally {
                pool.halt();
            }
        });
    }

    @Test
    public void testGroupingSetsManyKeysAcrossBatchesAndFrames() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            final TableData all = TableData.read(engine, "all_types");
            final int cLong = all.col("a_long");
            final int cInt = all.col("a_int");
            final int cDouble = all.col("a_double");
            final int cVarchar = all.col("a_varchar");
            final int cShort = all.col("a_short");
            final int cString = all.col("a_string");
            final int cBool = all.col("a_boolean");

            // Q0: CUBE(a_long, a_int) -> grouping sets g = 0, 1, 2, 3
            final StringBuilder exp0 = new StringBuilder("a_long\ta_int\tg\tc\ts\tf\tcd\n");
            for (int g = 0; g < 4; g++) {
                final boolean hasL = (g & 2) == 0;
                final boolean hasI = (g & 1) == 0;
                final Map<List<Object>, Object[]> groups = new LinkedHashMap<>();
                for (int r = 0; r < all.rowCount; r++) {
                    final Object lk = hasL ? all.joinKey(r, cLong) : NULL_KEY;
                    final Object ik = hasI ? all.joinKey(r, cInt) : NULL_KEY;
                    final List<Object> key = Arrays.asList(lk, ik);
                    Object[] st = groups.get(key);
                    if (st == null) {
                        final Set<Short> shorts = new HashSet<>();
                        shorts.add(all.getShort(r, cShort));
                        final double d = all.getDouble(r, cDouble);
                        final boolean dValid = !all.isNull[r][cDouble];
                        st = new Object[]{
                                hasL ? all.printed[r][cLong] : "null",
                                hasI ? all.printed[r][cInt] : "null",
                                1L,
                                dValid ? d : 0.0,
                                dValid,
                                all.printed[r][cVarchar],
                                shorts
                        };
                        groups.put(key, st);
                    } else {
                        st[2] = ((Long) st[2]) + 1L;
                        if (!all.isNull[r][cDouble]) {
                            st[3] = ((Double) st[3]) + all.getDouble(r, cDouble);
                            st[4] = Boolean.TRUE;
                        }
                        @SuppressWarnings("unchecked") final Set<Short> shorts = (Set<Short>) st[6];
                        shorts.add(all.getShort(r, cShort));
                    }
                }
                for (Object[] st : groups.values()) {
                    @SuppressWarnings("unchecked") final Set<Short> shorts = (Set<Short>) st[6];
                    exp0.append(st[0]).append('\t').append(st[1]).append('\t').append(g).append('\t')
                            .append(st[2]).append('\t')
                            .append((Boolean) st[4] ? formatDouble((Double) st[3]) : "null").append('\t')
                            .append(st[5]).append('\t').append(shorts.size()).append('\n');
                }
            }

            // Q1: ROLLUP(a_varchar, a_string) -> grouping sets g = 0, 1, 3
            final StringBuilder exp1 = new StringBuilder("a_varchar\ta_string\tg\tc\tm\n");
            for (int g : new int[]{0, 1, 3}) {
                final boolean hasV = (g & 2) == 0;
                final boolean hasS = (g & 1) == 0;
                final Map<List<Object>, Object[]> groups = new LinkedHashMap<>();
                for (int r = 0; r < all.rowCount; r++) {
                    final Object vk = hasV ? all.joinKey(r, cVarchar) : NULL_KEY;
                    final Object sk = hasS ? all.joinKey(r, cString) : NULL_KEY;
                    final List<Object> key = Arrays.asList(vk, sk);
                    Object[] st = groups.get(key);
                    final boolean lValid = !all.isNull[r][cLong];
                    final long lv = all.getLong(r, cLong);
                    if (st == null) {
                        st = new Object[]{
                                hasV ? all.printed[r][cVarchar] : "",
                                hasS ? all.printed[r][cString] : "",
                                1L,
                                lValid ? lv : Long.MIN_VALUE,
                                lValid
                        };
                        groups.put(key, st);
                    } else {
                        st[2] = ((Long) st[2]) + 1L;
                        if (lValid && (!(Boolean) st[4] || lv > (Long) st[3])) {
                            st[3] = lv;
                            st[4] = Boolean.TRUE;
                        }
                    }
                }
                for (Object[] st : groups.values()) {
                    exp1.append(st[0]).append('\t').append(st[1]).append('\t').append(g).append('\t')
                            .append(st[2]).append('\t')
                            .append((Boolean) st[4] ? Long.toString((Long) st[3]) : "null").append('\n');
                }
            }

            // Q2: GROUPING SETS ((a_int), (), (a_int)) WHERE a_boolean -> runs g = 0, 1, 0
            final StringBuilder exp2 = new StringBuilder("a_int\tg\tc\n");
            final Map<Object, Object[]> intGroups = new LinkedHashMap<>();
            long boolCount = 0;
            for (int r = 0; r < all.rowCount; r++) {
                if (!all.getBool(r, cBool)) {
                    continue;
                }
                boolCount++;
                final Object ik = all.joinKey(r, cInt);
                Object[] st = intGroups.get(ik);
                if (st == null) {
                    intGroups.put(ik, new Object[]{all.printed[r][cInt], 1L});
                } else {
                    st[1] = ((Long) st[1]) + 1L;
                }
            }
            for (Object[] st : intGroups.values()) {
                exp2.append(st[0]).append("\t0\t").append(st[1]).append('\n');
            }
            exp2.append("null\t1\t").append(boolCount).append('\n');
            for (Object[] st : intGroups.values()) {
                exp2.append(st[0]).append("\t0\t").append(st[1]).append('\n');
            }

            // by the column with the set of a row
            final String[][] queries = {
                    {"SELECT a_long, a_int, grouping_id(a_long, a_int) g, count() c, sum(a_double) s, first(a_varchar) f, count_distinct(a_short) cd FROM all_types GROUP BY CUBE(a_long, a_int)", "2", exp0.toString()},
                    {"SELECT a_varchar, a_string, grouping_id(a_varchar, a_string) g, count() c, max(a_long) m FROM all_types GROUP BY ROLLUP(a_varchar, a_string)", "2", exp1.toString()},
                    {"SELECT a_int, grouping(a_int) g, count() c FROM all_types WHERE a_boolean GROUP BY GROUPING SETS ((a_int), (), (a_int))", "1", exp2.toString()}
            };
            for (int pass = 0; pass < 2; pass++) {
                if (pass == 1) {
                    sqlExecutionContext.changePageFrameSizes(100, 1_000);
                }
                try {
                    for (String[] query : queries) {
                        final int runCol = Integer.parseInt(query[1]);
                        final String actual;
                        try (SqlCompiler compiler = engine.getSqlCompiler()) {
                            actual = printRows(compiler, sqlExecutionContext, query[0], QueryEngine.BATCH);
                        }
                        assertWithinNumericRule(sortedRuns(query[2], runCol), sortedRuns(actual, runCol));
                        assertBatch(query[0], actual, null);
                    }
                } finally {
                    if (pass == 1) {
                        sqlExecutionContext.restoreToDefaultPageFrameSizes();
                    }
                }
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
                for (boolean far : new boolean[]{false, true}) {
                    final String prefix = far ? "far_" : "";
                    final long mod = far ? 16_384L : 65_536L;
                    final StringBuilder expFull = new StringBuilder("id\tv\n");
                    final StringBuilder expFilt = new StringBuilder("id\tv\n");
                    for (long id = 1; id <= 12_288; id++) {
                        final long m = far ? (id * 3L % 33_600L - 16_800L) : (id * 11L % 131_904L - 65_952L);
                        final boolean matches = (m & 1L) == 0 && m >= -mod && m <= mod - 2;
                        if (!matches) {
                            expFull.append(id).append("\tnull\n");
                            if (id % 3 != 0) {
                                expFilt.append(id).append("\tnull\n");
                            }
                        } else {
                            final long r = (m + mod) / 2;
                            boolean anyFilt = false;
                            for (int c = 0; c < 4; c++) {
                                final long v = (r == 0 ? mod : r) + c * mod;
                                expFull.append(id).append('\t').append(v).append('\n');
                                if (id % 3 != 0 && v < id) {
                                    expFilt.append(id).append('\t').append(v).append('\n');
                                    anyFilt = true;
                                }
                            }
                            if (id % 3 != 0 && !anyFilt) {
                                expFilt.append(id).append("\tnull\n");
                            }
                        }
                    }
                    // Each key occurs in four different morsels. Compare the rows, including those of a mapped probe.
                    final String sql = "SELECT p.id, b.v FROM " + prefix + "p p LEFT JOIN " + prefix + "b b ON p.k = b.k";
                    partitioned.set(false);
                    assertParallelBatchUnordered(compiler, context, sql, expFull);
                    Assert.assertTrue(sql, partitioned.get());
                    assertParallelBatchUnordered(compiler, context, sql + " AND b.v < p.id WHERE p.id % 3 <> 0", expFilt);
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
                        final StringBuilder expected = new StringBuilder("id\tw\n");
                        for (long id = 1; id <= 20_000; id++) {
                            final int tk = (int) (id * 7L % 90_000L);
                            if (tk >= 1 && tk <= rows) {
                                expected.append(id).append('\t').append(tk).append('\n');
                            }
                        }
                        // Pin b as the build side so this test exercises b's 16,384-row partition threshold rather than building smaller t
                        final String sql = "SELECT /*+ leading(t b) */ t.id, b.w FROM (SELECT * FROM t WHERE id > 0) t JOIN (SELECT * FROM big WHERE k <= " + rows + ") b ON t." + key + " = b." + key;
                        isPartitioned.set(false);
                        assertParallelBatchUnordered(compiler, context, sql, expected);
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
                            final int step = key.equals("near") ? 40_000 : 2_000;
                            final StringBuilder expected = new StringBuilder("near\tv\n");
                            for (int pNear = 1; pNear <= 8_192; pNear++) {
                                if (pNear < step && pNear <= rows) {
                                    for (int v = pNear; v <= rows; v += step) {
                                        expected.append(pNear).append('\t').append(v).append('\n');
                                    }
                                } else {
                                    expected.append(pNear).append("\tnull\n");
                                }
                            }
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
                final long[] pKeys = new long[4_096];
                for (int i = 0; i < 4_096; i++) {
                    final long x = i + 1;
                    pKeys[i] = switch ((int) (x % 10)) {
                        case 0 -> Numbers.LONG_NULL;
                        case 1 -> -9223372036854775807L;
                        case 2 -> 9223372036854775807L;
                        default -> x % 7 - 3;
                    };
                }
                // Exercise holes, an overflowing span, dense ranges at both ends of LONG, and ordinary sparse keys.
                final String[] keySqls = {
                        "2 * (x % 4) - 3",
                        "CASE WHEN x % 2 = 0 THEN null ELSE 9223372036854775807L END",
                        "CASE WHEN x % 2 = 0 THEN null ELSE -9223372036854775807L END",
                        "9223372036854775807L - x % 2",
                        "x * 100 - 100",
                        "-2L"
                };
                for (int ki = 0; ki < keySqls.length; ki++) {
                    engine.execute("TRUNCATE TABLE b", context);
                    engine.execute("INSERT INTO b SELECT x, " + keySqls[ki] + " FROM long_sequence(8)", context);
                    final long[] bKeys = new long[8];
                    for (int j = 0; j < 8; j++) {
                        final long x = j + 1;
                        bKeys[j] = switch (ki) {
                            case 0 -> 2 * (x % 4) - 3;
                            case 1 -> x % 2 == 0 ? Numbers.LONG_NULL : 9223372036854775807L;
                            case 2 -> x % 2 == 0 ? Numbers.LONG_NULL : -9223372036854775807L;
                            case 3 -> 9223372036854775807L - x % 2;
                            case 4 -> x * 100 - 100;
                            case 5 -> -2L;
                            default -> throw new AssertionError();
                        };
                    }
                    final StringBuilder expected = new StringBuilder("id\tv\n");
                    for (int i = 0; i < 4_096; i++) {
                        for (int j = 0; j < 8; j++) {
                            if (pKeys[i] == bKeys[j]) {
                                expected.append(i + 1).append('\t').append(j + 1).append('\n');
                            }
                        }
                    }
                    context.setQueryEngine(QueryEngine.BATCH);
                    TestUtils.assertEquals(sql, sortedRows(expected), sortedRows(printFactoryRows(factory, context)));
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
                    final long[] keyVals = {2L, Numbers.LONG_NULL, 9L, 2L, 3L, 3L};
                    final boolean withLt = !predicate.isEmpty();
                    for (int i = 0; i < selected.length; i++) {
                        engine.execute("TRUNCATE TABLE b", context);
                        engine.execute("INSERT INTO b SELECT CASE WHEN x <= " + selected[i]
                                + " THEN x * 3 + 1 ELSE 0 END, " + keys[i] + " FROM long_sequence(1_000)", context);
                        final StringBuilder expected = new StringBuilder("id\tid1\n");
                        for (int bx = 1; bx <= selected[i]; bx++) {
                            final long bid = bx * 3L + 1L;
                            for (long pid = 1; pid <= 1_000; pid++) {
                                final long pk = pid % 3 == 0 ? Numbers.LONG_NULL : pid % 5;
                                if (pk == keyVals[i] && (!withLt || bid < pid)) {
                                    expected.append(bid).append('\t').append(pid).append('\n');
                                }
                            }
                        }
                        context.setQueryEngine(QueryEngine.BATCH);
                        TestUtils.assertEquals(expected, printFactoryRows(factory, context));
                    }
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            }
            // A larger probe snapshot uses workers again. Compiling this execution also refreshes its size guards.
            engine.execute("INSERT INTO p SELECT x + 1_000, x % 5 FROM long_sequence(4_096)", context);
            final StringBuilder largerExpected = new StringBuilder("id\tid1\n");
            for (long pid = 1; pid <= 1_000; pid++) {
                if (pid % 3 != 0 && pid % 5 == 3) {
                    largerExpected.append("4\t").append(pid).append('\n');
                }
            }
            for (long x = 1; x <= 4_096; x++) {
                if (x % 5 == 3) {
                    largerExpected.append("4\t").append(x + 1_000).append('\n');
                }
            }
            assertParallelBatchOrdered(compiler, context,
                    "SELECT b.id, p.id FROM b JOIN p ON b.k = p.k WHERE b.id % 3 = 1 ORDER BY b.id, p.id",
                    largerExpected);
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
            final List<int[]> tu = new ArrayList<>();
            for (int id = 1; id <= 2_000; id++) {
                final int k = id % 6;
                if (k < 5) {
                    final int v1 = k == 0 ? 50 : k * 10;
                    tu.add(new int[]{id, v1});
                    tu.add(new int[]{id, v1 + 50});
                }
            }
            final int[] w1Lo = new int[300];
            for (int x = 1; x <= 300; x++) {
                w1Lo[x - 1] = x * 7 - 300;
            }
            final boolean[] w1Matched = new boolean[300];
            final StringBuilder exp1 = new StringBuilder("id\tv\tlo\n");
            for (int[] row : tu) {
                boolean matched = false;
                for (int wi = 0; wi < w1Lo.length; wi++) {
                    if (row[0] >= w1Lo[wi] && row[0] < w1Lo[wi] + 3) {
                        exp1.append(row[0]).append('\t').append(row[1]).append('\t').append(w1Lo[wi]).append('\n');
                        w1Matched[wi] = true;
                        matched = true;
                    }
                }
                if (!matched) {
                    exp1.append(row[0]).append('\t').append(row[1]).append("\tnull\n");
                }
            }
            for (int wi = 0; wi < w1Lo.length; wi++) {
                if (!w1Matched[wi]) {
                    exp1.append("null\tnull\t").append(w1Lo[wi]).append('\n');
                }
            }
            final StringBuilder exp2 = new StringBuilder("id\tv\tc\n");
            for (int x = 4; x <= 700; x++) {
                final int lo = (x / 2) * 7 - 300;
                final long c = x * 100L;
                boolean matched = false;
                for (int[] row : tu) {
                    if (row[0] >= lo && row[0] < lo + 3) {
                        matched = true;
                        if (c > row[0]) {
                            exp2.append(row[0]).append('\t').append(row[1]).append('\t').append(c).append('\n');
                        }
                    }
                }
                if (!matched) {
                    exp2.append("null\tnull\t").append(c).append('\n');
                }
            }
            assertOpenFailuresReleaseSharedObjectsBatch(engine, compiler, context,
                    "SELECT t.id, u.v, w.lo FROM t JOIN u ON t.k = u.k FULL JOIN (SELECT (x * 7 - 300)::INT lo FROM long_sequence(300)) w ON " + window,
                    exp1, false);
            assertOpenFailuresReleaseSharedObjectsBatch(engine, compiler, context,
                    "SELECT t.id, u.v, w.c FROM t JOIN u ON t.k = u.k RIGHT JOIN (SELECT * FROM w WHERE c > 300) w ON " + window
                            + " WHERE t.id IS NULL OR w.c > t.id",
                    exp2, false);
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
            final String sql = "SELECT k,count(*) FROM count_runs WHERE id <= :hi";
            context.getBindVariableService().setLong("hi", 786433);
            assertPlanLine(compiler, context, sql, "Partial Group By", 4);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory counts = compiler.compile(sql, context).getRecordCursorFactory()) {
                for (long hi : new long[]{786433, 2, 131072, 0, 196613, 786433}) {
                    context.getBindVariableService().setLong("hi", hi);
                    final Map<Integer, Long> freq = new HashMap<>();
                    for (long x = 1; x <= hi; x++) {
                        final int k;
                        if (x <= 65_536) {
                            k = (int) (x % 8192 - 4096);
                        } else if (x <= 98_304) {
                            k = (int) (x % 4096 - 2048);
                        } else if (x <= 131_072) {
                            k = (int) (2147479552L + (x - 1) % 4096);
                        } else if (x <= 163_840) {
                            k = (int) (-2147483648L + (x - 1) % 4096);
                        } else if ((x <= 196_613 && x % 127 == 65) || (x > 196_613 && x <= 720_901)) {
                            k = -21;
                        } else {
                            k = (int) (x % 8192 - 4096);
                        }
                        freq.merge(k, 1L, Long::sum);
                    }
                    final StringBuilder expected = new StringBuilder("k\tcount\n");
                    for (Map.Entry<Integer, Long> e : freq.entrySet()) {
                        final int k = e.getKey();
                        expected.append(k == Numbers.INT_NULL ? "null" : Integer.toString(k)).append('\t').append(e.getValue()).append('\n');
                    }
                    TestUtils.assertEquals(sql, sortedRows(expected), sortedRows(printFactoryRows(counts, context)));
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testJoinBindVariables() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x::int id, (x % 60)::int k, timestamp_sequence('2024-01-01', 600_000_000) ts FROM long_sequence(1_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u AS (SELECT x::int k, (x * 3)::long v FROM long_sequence(50))");
            final String[] queries = {
                    "SELECT t.id, u.v FROM t LEFT JOIN u ON t.k = u.k AND u.v > $1 WHERE t.id < $2",
                    "SELECT t.id, u.v FROM t JOIN u ON t.k = u.k WHERE t.id + u.v > $1",
                    "SELECT t.id, u.v FROM t JOIN (SELECT * FROM u WHERE v < $1) u ON t.k = u.k"
            };
            final long[][][] allBindings = {
                    {{0, 100}, {90, 300}, {1_000, 20}, {-1, 0}},
                    {{0}, {500}, {2_000}},
                    {{10}, {100}, {0}}
            };
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                for (int qi = 0; qi < queries.length; qi++) {
                    bindVariableService.clear();
                    try (RecordCursorFactory factory = select(queries[qi])) {
                        for (long[] bindings : allBindings[qi]) {
                            for (int i = 0; i < bindings.length; i++) {
                                bindVariableService.setLong(i, bindings[i]);
                            }
                            final StringBuilder expected = new StringBuilder("id\tv\n");
                            for (int id = 1; id <= 1_000; id++) {
                                final int k = id % 60;
                                final boolean inU = k >= 1 && k <= 50;
                                final long v = k * 3L;
                                if (qi == 0) {
                                    if (id < bindings[1]) {
                                        if (inU && v > bindings[0]) {
                                            expected.append(id).append('\t').append(v).append('\n');
                                        } else {
                                            expected.append(id).append("\tnull\n");
                                        }
                                    }
                                } else if (qi == 1) {
                                    if (inU && id + v > bindings[0]) {
                                        expected.append(id).append('\t').append(v).append('\n');
                                    }
                                } else {
                                    if (inU && v < bindings[0]) {
                                        expected.append(id).append('\t').append(v).append('\n');
                                    }
                                }
                            }
                            TestUtils.assertEquals(queries[qi], sortedRows(expected), sortedRows(printFactoryRows(factory, sqlExecutionContext)));
                        }
                    }
                }
            } finally {
                bindVariableService.clear();
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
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
            final int[] ppK = new int[5_000];
            final long[] ppId = new long[5_000];
            for (int x = 1; x <= 5_000; x++) {
                ppK[x - 1] = x % 11 == 0 ? Numbers.INT_NULL : x % 40;
                ppId[x - 1] = x;
            }
            final int[] ddK = new int[3_000];
            final long[] ddV = new long[3_000];
            for (int x = 1; x <= 3_000; x++) {
                ddK[x - 1] = x % 13 == 0 ? Numbers.INT_NULL : x % 60;
                ddV[x - 1] = x;
            }
            final int[] ddEvenK = new int[1_500];
            final long[] ddEvenV = new long[1_500];
            for (int i = 0; i < 1_500; i++) {
                final int x = (i + 1) * 2;
                ddEvenK[i] = x % 13 == 0 ? Numbers.INT_NULL : x % 60;
                ddEvenV[i] = x;
            }
            final int[] emptyK = new int[0];
            final long[] emptyV = new long[0];
            final int[] ppJoinDK = {1, 2, 3, 4};
            final long[] ppJoinDId = {1, 2, 3, 4};
            final int[][] buildKs = {ddK, emptyK, ddEvenK};
            final long[][] buildVs = {ddV, emptyV, ddEvenV};
            final String[] buildSqls = {"dd", "none", "(SELECT * FROM dd WHERE v % 2 = 0)"};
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
                    assertParallelBatchOrdered(compiler, context, sql, "count\n" + counts[i] + "\n");
                    assertParallelBatchOrdered(compiler, context, residual, "count\n" + residualCounts[i] + "\n");
                    for (int bi = 0; bi < buildSqls.length; bi++) {
                        final String joined = "SELECT count(*) FROM pp " + kinds[i] + " " + buildSqls[bi] + " b ON pp.k = b.k";
                        assertParallelBatchOrdered(compiler, context, joined,
                                countKeyedJoin(ppK, ppId, buildKs[bi], buildVs[bi], i, 0));
                        assertParallelBatchOrdered(compiler, context, joined + " AND b.v % 3 <> pp.id % 3",
                                countKeyedJoin(ppK, ppId, buildKs[bi], buildVs[bi], i, 1));
                    }
                    assertParallelBatchOrdered(compiler, context, chain, countKeyedJoin(ppJoinDK, ppJoinDId, ddK, ddV, i, 0));
                    assertParallelBatchOrdered(compiler, context, chain + " AND dd.v >= pp.id",
                            countKeyedJoin(ppJoinDK, ppJoinDId, ddK, ddV, i, 2));
                    // an empty probe input leaves every build row of a RIGHT or FULL step unmatched
                    assertParallelBatchOrdered(compiler, context, "SELECT count(*) FROM pe " + kinds[i] + " dd ON pe.k = dd.k",
                            countKeyedJoin(emptyK, emptyV, ddK, ddV, i, 0));
                    assertParallelBatchOrdered(compiler, context, "SELECT count(*) FROM dd " + kinds[i] + " pp ON pp.k = dd.k",
                            countKeyedJoin(ddK, ddV, ppK, ppId, i, 0));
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
                    final StringBuilder expected = new StringBuilder("id\tv\tc\tid1\n");
                    for (int tid = 1; tid <= 200; tid++) {
                        final int k = tid % 6;
                        final int j = tid % 4;
                        if (k != 0 && j != 0) {
                            final int c = j * 100;
                            for (int yid = c; yid <= 16_000; yid += 401) {
                                expected.append(tid).append('\t').append(k).append('\t').append(c).append('\t').append(yid).append('\n');
                            }
                        }
                    }
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        actual.clear();
                        CursorPrinter.println(cursor, factory.getMetadata(), actual);
                    }
                    breaker.reset();
                    TestUtils.assertEquals(cancelled, sortedRows(expected), sortedRows(actual));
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
                final StringBuilder uFull = new StringBuilder("id\tv\n");
                final StringBuilder uAgg = new StringBuilder("id\tf\tl\n");
                final StringBuilder uwFull = new StringBuilder("id\tv\n");
                final StringBuilder uwAgg = new StringBuilder("id\tf\tl\n");
                for (int id = 1; id <= 300; id++) {
                    final int k = id % 50;
                    final int uFirst = k == 0 ? 50 : k;
                    final int uLast = k == 0 ? 4_000 : 3_950 + k;
                    uAgg.append(id).append('\t').append(uFirst).append('\t').append(uLast).append('\n');
                    final int wFirst = k == 0 ? 50 : k;
                    final int wLast = k == 0 ? 150 : 100 + k;
                    uwAgg.append(id).append('\t').append(uFirst * 1_000L + wFirst).append('\t').append(uLast * 1_000L + wLast).append('\n');
                    for (int uv = uFirst; uv <= 4_000; uv += 50) {
                        uFull.append(id).append('\t').append(uv).append('\n');
                        for (int wm = wFirst; wm <= 150; wm += 50) {
                            uwFull.append(id).append('\t').append(uv * 1_000L + wm).append('\n');
                        }
                    }
                }
                final String uFullStr = uFull.toString();
                final String uAggStr = uAgg.toString();
                final String uwFullStr = uwFull.toString();
                final String uwAggStr = uwAgg.toString();
                for (boolean isFullFat : new boolean[]{false, true}) {
                    compiler.setFullFatJoins(isFullFat);
                    for (String build : new String[]{held, reversed, derived}) {
                        final boolean isReversed = build == reversed;
                        final boolean isDerived = build == derived;
                        final String fullPool = isDerived ? uwFullStr : uFullStr;
                        final String aggExpected = isDerived ? uwAggStr : uAggStr;
                        final String[] buildQueries = {
                                "SELECT t.id, u.v FROM t LEFT JOIN " + build + " ON t.k = u.k" + residual,
                                "SELECT t.id, u.v FROM t LEFT JOIN " + build + " ON t.k = u.k" + residual + " LIMIT 7",
                                "SELECT t.id, u.v FROM t LEFT JOIN " + build + " ON t.k = u.k" + residual + " LIMIT -7",
                                "SELECT t.id, min(u.v) f, max(u.v) l FROM t LEFT JOIN " + build + " ON t.k = u.k" + residual + " ORDER BY t.id"
                        };
                        for (int qi = 0; qi < buildQueries.length; qi++) {
                            final String sql = buildQueries[qi];
                            final StringSink actual = new StringSink();
                            holdOn.set(isReversed ? 4_000 : 1);
                            releaseOn.set(isReversed ? 1 : 4_000);
                            released.set(new CountDownLatch(1));
                            try {
                                withQueryEngine(QueryEngine.BATCH, context, () -> TestUtils.printSql(compiler, context, sql, actual));
                            } finally {
                                released.set(null);
                            }
                            Assert.assertFalse(sql, isGuardFired.get());
                            if (qi == 0) {
                                TestUtils.assertEquals(sql, sortedRows(fullPool), sortedRows(actual));
                            } else if (qi == 1 || qi == 2) {
                                assertBatchLimitFromPool(sql, fullPool, 7, actual);
                            } else {
                                TestUtils.assertEquals(sql, aggExpected, actual);
                            }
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
                final StringBuilder expInnerY = new StringBuilder("id\tv\tc\tid1\n");
                final StringBuilder expLeftYe = new StringBuilder("id\tv\tc\tid1\n");
                final StringBuilder expAllLeft = new StringBuilder("id\tv\tc\tid1\n");
                for (int tid = 1; tid <= 200; tid++) {
                    final int k = tid % 6;
                    final int j = tid % 4;
                    expAllLeft.append(tid).append('\t')
                            .append(k != 0 ? Integer.toString(k) : "null").append('\t')
                            .append(j != 0 ? Integer.toString(j * 100) : "null").append("\tnull\n");
                    if (k != 0 && j != 0) {
                        final int c = j * 100;
                        expLeftYe.append(tid).append('\t').append(k).append('\t').append(c).append("\tnull\n");
                        for (int yid = c; yid <= 16_000; yid += 401) {
                            expInnerY.append(tid).append('\t').append(k).append('\t').append(c).append('\t').append(yid).append('\n');
                        }
                    }
                }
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
                TestUtils.assertEquals(sql, sortedRows(expInnerY), sortedRows(actual));
                Assert.assertFalse(isVolatileEarly.get());
                Assert.assertTrue(TestLatchedCounterFunctionFactory.getCount() > 0);
                TestLatchedCounterFunctionFactory.reset(null);
                assertParallelBatchUnordered(compiler, context, "SELECT t.id, u.v, w.c, ye.id" + joins + " LEFT JOIN ye ON w.c = ye.c", expLeftYe);
                assertParallelBatchUnordered(compiler, context, "SELECT t.id, u.v, w.c, ye.id FROM t LEFT JOIN u ON t.k = u.k"
                        + " LEFT JOIN (SELECT * FROM w WHERE see_w(j) > 0) w ON t.j = w.j LEFT JOIN ye ON w.c = ye.c", expAllLeft);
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
            final String scanExpected = "k\tab\tsb\tob\tc\n0\t8\t1024\t12\t100\n1\t9\t1025\t13\t100\n2\t10\t1026\t14\t100\n3\t11\t1027\t15\t100\n";
            final String joinExpected = "k\tab\tsb\tc\nnull\t0\t0\t30\n0\t8\t1024\t3000\n1\t9\t1025\t3000\n2\t10\t1026\t3000\n3\t11\t1027\t3000\n";
            final String layoutExpected = "k\tab\tsb\tc\tsum\nnull\t0\t0\t30\t\n0\t8\t1024\t3000\t0\n1\t9\t1025\t3000\t3000\n2\t10\t1026\t3000\t6000\n3\t11\t1027\t3000\t9000\n";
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
                TestUtils.assertEquals(scanExpected, actual);
                TestUtils.printSql(compiler, context, join, actual);
                TestUtils.assertEquals(joinExpected, actual);
            } finally {
                context.setQueryEngine(previousEngine);
            }
            assertParallelBatchOrdered(compiler, context, scan, scanExpected);
            assertParallelBatchOrdered(compiler, context, join, joinExpected);
            assertParallelBatchUnordered(compiler, context, layout, layoutExpected);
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
                final StringBuilder expected = new StringBuilder("id\tv\tc\tid1\n");
                for (int tid = 1; tid <= 200; tid++) {
                    final int k = tid % 6;
                    final int j = tid % 4;
                    if (k != 0 && j != 0) {
                        final int c = j * 100;
                        for (int yid = c; yid <= 16_000; yid += 401) {
                            expected.append(tid).append('\t').append(k).append('\t').append(c).append('\t').append(yid).append('\n');
                        }
                    }
                }
                final StringSink actual = new StringSink();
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
                TestUtils.assertEquals(sql, sortedRows(expected), sortedRows(actual));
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
            final long[] groupSums = new long[10];
            for (long x = 1; x <= 20_000; x++) {
                groupSums[(int) (x % 10)] += x;
            }
            final StringBuilder exp0 = new StringBuilder("k\ts\tid\n");
            for (int k = 0; k < 10; k++) {
                for (int id = k == 0 ? 400 : k; id <= 16_000; id += 400) {
                    exp0.append(k).append('\t').append(groupSums[k]).append('\t').append(id).append('\n');
                }
            }
            final StringBuilder exp1 = new StringBuilder("k\ts\tid\n");
            exp1.append("0\t").append(groupSums[0]).append("\tnull\n");
            for (int k = 1; k < 10; k++) {
                for (int id = k; id <= 16_000; id += 400) {
                    exp1.append(k).append('\t').append(groupSums[k]).append('\t').append(id).append('\n');
                }
            }
            final String[] expectedRows = {sortedRows(exp0), sortedRows(exp1)};
            context.changePageFrameSizes(64, 64);
            final QueryEngine previousEngine = context.getQueryEngine();
            try {
                for (int qi = 0; qi < queries.length; qi++) {
                    final String sql = queries[qi];
                    final String expected = expectedRows[qi];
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
                final StringBuilder expected = new StringBuilder("id\tv\tc\tid1\n");
                for (int tid = 1; tid <= 2_000; tid++) {
                    final int k = tid % 6;
                    final int j = tid % 4;
                    if (k != 0 && j != 0) {
                        final int c = j * 100;
                        for (int yid = c; yid <= 16_000; yid += 401) {
                            expected.append(tid).append('\t').append(k).append('\t').append(c).append('\t').append(yid).append('\n');
                        }
                    }
                }
                final StringSink actual = new StringSink();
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
                TestUtils.assertEquals(sql, sortedRows(expected), sortedRows(actual));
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
                final StringBuilder expected = new StringBuilder("id\tv\tc\tid1\n");
                long totalCount = 0;
                for (int tid = 1; tid <= 2_000; tid++) {
                    final int k = tid % 6;
                    final int j = tid % 4;
                    if (k != 0 && j != 0) {
                        final int c = j * 100;
                        for (int yid = c; yid <= 16_000; yid += 401) {
                            expected.append(tid).append('\t').append(k).append('\t').append(c).append('\t').append(yid).append('\n');
                            totalCount++;
                        }
                    }
                }
                assertParallelBatchUnordered(compiler, context, "SELECT t.id, u.v, w.c, y.id" + joins + " JOIN y ON w.c = y.c", expected);
                assertParallelBatchUnordered(compiler, context, "SELECT t.id, u.v, w.c, y.id" + joins + " LEFT JOIN y ON w.c = y.c", expected);
                assertParallelBatchOrdered(compiler, context, "SELECT count(*)" + joins + " JOIN y ON w.c = y.c", "count\n" + totalCount + "\n");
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
                    assertBatchJoinOrder("SELECT l.id, s.id FROM (" + input + ") l JOIN small_input s ON s.k = l.k", "id\tid1\n" + b[2], false);
                    assertBatchJoinOrder("SELECT l.id, s.id FROM (" + input + ") l FULL JOIN small_input s ON s.k = l.k WHERE l.id IS NOT NULL OR s.id IS NULL", "id\tid1\n" + b[2], false);
                    assertBatchJoinOrder("SELECT s.id, l.id FROM small_input s JOIN (" + input + ") l ON s.k = l.k", "id\tid1\n" + b[3], false);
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
                assertBatchJoinOrder("SELECT a.id, b.v FROM (SELECT id, k FROM p LIMIT :lo, :hi) a JOIN " + b[2] + " b ON a.k = b.k", "id\tv\n" + b[3], false);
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
                assertBatchJoinOrder("SELECT a.x, b.v FROM (SELECT x::int x FROM long_sequence(:n)) a JOIN q b ON a.x = b.k", "x\tv\n" + c[1], false);
                assertBatchJoinOrder("SELECT a.x, b.v FROM (SELECT generate_series::int x FROM generate_series(1, :n)) a JOIN q b ON a.x = b.k",
                        "x\tv\n" + c[2], false);
            }
            bindVariableService.setStr("e", "2024-02-01");
            assertBatchJoinOrder("SELECT a.x, b.v FROM (SELECT month(generate_series) x FROM generate_series('2024-01-01', :e, '1M')) a JOIN q b ON a.x = b.k",
                    "x\tv\n1\t100\n2\t200\n", false);
            // LIMIT n, n returns no row whether or not its input reports its rows
            bindVariableService.setLong("lo", -2);
            bindVariableService.setLong("hi", -2);
            assertBatchJoinOrder("SELECT l.id, s.id FROM (SELECT id, k FROM large_input WHERE id > 0 LIMIT :lo, :hi) l JOIN small_input s ON s.k = l.k", "id\tid1\n", false);
            // a LIMIT over a filter, a filter and a limited sort report no rows, so the join hashes the slave and follows
            // the master
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            bindVariableService.setLong("lo", -3);
            bindVariableService.setLong("hi", 0);
            assertBatchJoinOrder("SELECT l.id, s.id FROM (SELECT id, k FROM large_input WHERE id % 2 = 0 AND id <= 200_000 LIMIT :lo, :hi) l JOIN small_input s ON s.k = l.k",
                    "id\tid1\n199996\t99997\n199998\t99999\n200000\t1\n", false);
            bindVariableService.setLong("lo", 0);
            bindVariableService.setLong("hi", 3);
            assertBatchJoinOrder("SELECT l.id, s.id FROM (SELECT id, k FROM large_input WHERE id >= 99_999 LIMIT :lo, :hi) l JOIN small_input s ON s.k = l.k",
                    "id\tid1\n99999\t100000\n100000\t1\n100001\t2\n", false);
            bindVariableService.setLong("lo", 99_998);
            bindVariableService.setLong("hi", 100_001);
            assertBatchJoinOrder("SELECT l.id, s.id FROM (SELECT id, k FROM (SELECT id, k FROM large_input LIMIT :lo, :hi) WHERE k > 0) l JOIN small_input s ON s.k = l.k",
                    "id\tid1\n99999\t100000\n100000\t1\n100001\t2\n", false);
            bindVariableService.setLong("lo", 0);
            bindVariableService.setLong("hi", 3);
            assertBatchJoinOrder("SELECT l.id, s.id FROM (SELECT id, k FROM large_input WHERE id <= 200_000 ORDER BY id DESC LIMIT :lo, :hi) l JOIN small_input s ON s.k = l.k",
                    "id\tid1\n200000\t1\n199999\t100000\n199998\t99999\n", false);
            bindVariableService.setLong("n", 5);
            assertBatchJoinOrder("SELECT l.id, s.id FROM (SELECT id, k FROM (SELECT id, k FROM large_input LIMIT :n) ORDER BY id DESC LIMIT :lo, :hi) l JOIN small_input s ON s.k = l.k",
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
            final StringBuilder q1 = new StringBuilder("sv\tid\n");
            final StringBuilder q2 = new StringBuilder("sv\tid\n");
            final StringBuilder q3 = new StringBuilder("sv\tid\n");
            final StringBuilder q5 = new StringBuilder("id\tsv\n");
            final StringBuilder q6 = new StringBuilder("id\tsv\n");
            final StringBuilder q7 = new StringBuilder("id\tsv\n");
            final StringBuilder q8 = new StringBuilder("id\tsv\n");
            final StringBuilder q9 = new StringBuilder("sv\tid\n");
            final StringBuilder q10 = new StringBuilder("sv\tid\n");
            final StringBuilder q11 = new StringBuilder("id\tsv\n");
            for (int id = 1; id <= 5_000; id++) {
                final int k = id % 20;
                final boolean inS = k >= 1 && k <= 10;
                final long sv = k * 100L;
                final boolean mod3 = id % 3 == 0;
                final boolean inHour1 = id >= 61 && id <= 120;
                if (inS) {
                    q1.append(sv).append('\t').append(id).append('\n');
                    if (mod3) {
                        q2.append(sv).append('\t').append(id).append('\n');
                        q5.append(id).append('\t').append(sv).append('\n');
                    }
                    if (inHour1) {
                        q3.append(sv).append('\t').append(id).append('\n');
                        q7.append(id).append('\t').append(sv).append('\n');
                        if (k <= 7) {
                            q8.append(id).append('\t').append(sv).append('\n');
                        }
                    }
                    if (sv > 300) {
                        q6.append(id).append('\t').append(sv).append('\n');
                    }
                }
                q9.append(inS ? Long.toString(sv) : "null").append('\t').append(id).append('\n');
                if (mod3) {
                    q10.append(inS ? Long.toString(sv) : "null").append('\t').append(id).append('\n');
                }
                q11.append(id).append('\t').append(inS && sv > id ? Long.toString(sv) : "null").append('\n');
            }
            // the plan hashes the smaller master and the output follows the slave
            assertBatchJoinUnordered("SELECT s.sv, b.id FROM s JOIN b ON s.k = b.k", q1.toString(), null);
            assertBatchUnordered("SELECT s.sv, b.id FROM s JOIN b ON s.k = b.k WHERE b.id % 3 = 0", q2.toString());
            assertBatchUnordered("SELECT s.sv, b.id FROM s JOIN (SELECT * FROM b WHERE ts IN '2024-01-01T01') b ON s.k = b.k", q3.toString());
            assertBatchJoinUnordered("SELECT s.sv, b.id FROM (SELECT * FROM s WHERE rnd_double() < 2) s JOIN b ON s.k = b.k WHERE b.id % 3 = 0", q2.toString(), null);
            assertBatchJoinUnordered("SELECT b.id, s.sv FROM b JOIN s ON s.k = b.k WHERE b.id % 3 = 0", q5.toString(), null);
            assertBatchJoinUnordered("SELECT b.id, s.sv FROM b JOIN s ON s.k = b.k WHERE s.sv > 300", q6.toString(), null);
            assertBatchJoinUnordered("SELECT b.id, s.sv FROM (SELECT * FROM b WHERE ts IN '2024-01-01T01') b JOIN s ON s.k = b.k", q7.toString(), null);
            assertBatchJoinUnordered("SELECT b.id, s.sv FROM (SELECT * FROM b WHERE ts IN '2024-01-01T01') b JOIN (SELECT * FROM s LIMIT 7) s ON s.k = b.k", q8.toString(), null);
            assertBatchJoinUnordered("SELECT s.sv, b.id FROM s FULL JOIN b ON s.k = b.k", q9.toString(), null);
            assertBatchJoinUnordered("SELECT s.sv, b.id FROM s FULL JOIN b ON s.k = b.k WHERE b.id % 3 = 0 OR b.id IS NULL", q10.toString(), null);
            assertBatchJoinUnordered("SELECT b.id, s.sv FROM b FULL JOIN s ON s.k = b.k AND s.sv > b.id", q11.toString(), null);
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
            final StringBuilder eNullRows = new StringBuilder("k\tn\n");
            for (int n = 1; n <= 14; n++) {
                eNullRows.append("null\t").append(n).append('\n');
            }
            final StringBuilder dNullRows = new StringBuilder("k\tn\tid\n");
            for (int id = 1; id <= 30; id++) {
                dNullRows.append("null\tnull\t").append(id).append('\n');
            }
            final StringBuilder gNullRows = new StringBuilder("k\tid\n");
            for (int k = 0; k < 10; k++) {
                gNullRows.append(k).append("\tnull\n");
            }
            // {sql, rows of t read, rows of e read, expected rows}
            final Object[][] queries = {
                    {"SELECT g.k, d.id" + groups + none, 0, 0, "k\tid\n"},
                    {"SELECT g.k, e.n" + groups + "JOIN " + e + none, 0, 0, "k\tn\n"},
                    {"SELECT g.k, e.n" + groups + none + "JOIN " + e, 0, 14, "k\tn\n"},
                    {"SELECT g.k, e.n" + groups + none + "RIGHT JOIN " + e, 0, 14, eNullRows.toString()},
                    {"SELECT g.k, e.n, f.id" + groups + "JOIN " + e + none + "FULL JOIN d f ON g.k = f.k", 0, 0, dNullRows.toString()},
                    {"SELECT count()" + groups + none + "RIGHT JOIN " + e, 0, 14, "count\n14\n"},
                    {"SELECT count()" + groups + none + "FULL JOIN " + e, 0, 14, "count\n14\n"},
                    {"SELECT g.k, d.id" + groups + "LEFT " + none, 20_000, 0, gNullRows.toString()},
                    {"SELECT g.k, e.n" + noGroups + "JOIN " + e, 20_000, 14, "k\tn\n"},
                    {"SELECT g.k, e.n" + noGroups + "FULL JOIN " + e, 20_000, 14, eNullRows.toString()},
                    {"SELECT count()" + noGroups + "FULL JOIN " + e, 20_000, 14, "count\n14\n"},
            };
            final QueryEngine previousEngine = context.getQueryEngine();
            try {
                for (Object[] query : queries) {
                    final String sql = (String) query[0];
                    final String expected = sortedRows((String) query[3]);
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
            final TableData all = TableData.read(engine, "all_types");
            final int cInt = all.col("a_int");
            final int cLong = all.col("a_long");
            final Map<Integer, long[]> intStats = new HashMap<>();
            for (int r = 0; r < all.rowCount; r++) {
                final int k = all.getInt(r, cInt);
                final long[] st = intStats.computeIfAbsent(k, _ -> new long[3]);
                st[0]++;
                if (!all.isNull[r][cLong]) {
                    st[1] += all.getLong(r, cLong);
                    st[2]++;
                }
            }
            long expectedRows = 0;
            long expectedSum = 0;
            boolean hasNonNullLong = false;
            for (long[] st : intStats.values()) {
                expectedRows += st[0] * st[0];
                if (st[2] > 0) {
                    expectedSum += st[1] * st[0];
                    hasNonNullLong = true;
                }
            }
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
                Assert.assertEquals(expectedRows, count(factory, sqlExecutionContext));
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            assertBatch("SELECT count() c, sum(a.a_long) s FROM all_types a JOIN all_types b ON a.a_int = b.a_int",
                    "c\ts\n" + expectedRows + "\t" + (hasNonNullLong ? Long.toString(expectedSum) : "null") + "\n", null);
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
                final StringBuilder expectedRows = new StringBuilder("id\tid1\n");
                for (int tid = 100; tid <= 800; tid += 100) {
                    for (int yid = tid; yid <= 300_000; yid += 1_000) {
                        expectedRows.append(tid).append('\t').append(yid).append('\n');
                    }
                }
                final String expected = sortedRows(expectedRows);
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
                    final boolean isFar = "far".equals(key);
                    final StringBuilder expected = new StringBuilder("id\t").append(key).append("\tid1\n");
                    for (int tid = 1; tid <= 200; tid++) {
                        final int j = tid % 4;
                        if (j != 0) {
                            final int c = j * 100;
                            final long wVal = isFar ? c * 1_000_003L : c;
                            for (int yid = c; yid <= 270_000; yid += 4_001) {
                                expected.append(tid).append('\t').append(wVal).append('\t').append(yid).append('\n');
                            }
                        }
                    }
                    final String sql = "SELECT t.id, w." + key + ", y.id FROM t JOIN w ON t.j = w.j JOIN y ON w." + key + " = y." + key;
                    second.set(new CountDownLatch(1));
                    isFirst.set(true);
                    TestUtils.assertEquals(sql, sortedRows(expected), sortedRows(printRows(compiler, context, sql, QueryEngine.BATCH)));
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
                final StringBuilder chainExpected = new StringBuilder("sv\tid\tc\n");
                for (int id = 1; id <= 5_000; id++) {
                    final int j = id % 4;
                    if (j != 0) {
                        chainExpected.append(j * 100).append('\t').append(id).append('\t').append(id).append('\n');
                    }
                }
                final String expected = chainExpected.toString();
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
                assertParallelBatchLimited(compiler, context, chain + " LIMIT 5", expected, 5);
                assertParallelBatchLimited(compiler, context, chain + " LIMIT -5", expected, 5);
                final String full = "SELECT s.sv, b.id FROM s FULL JOIN b ON s.k = b.j";
                plan = explainBatch(compiler, context, full);
                TestUtils.assertContains(plan, "builds the input that reports fewer rows when it executes and probes the other");
                Assert.assertEquals(plan, 1, countPlanLines(plan, "Ordered Gather", 1));
                Assert.assertEquals(plan, 2, countPlanLines(plan, "Table Scan", 4));
                final StringBuilder fullBase = new StringBuilder("sv\tid\n");
                for (int id = 1; id <= 5_000; id++) {
                    final int j = id % 4;
                    fullBase.append(j != 0 ? Integer.toString(j * 100) : "null").append('\t').append(id).append('\n');
                }
                for (int k = 4; k <= 10; k++) {
                    fullBase.append(k * 100).append("\tnull\n");
                }
                final String fullExpected0 = sortedRows(fullBase);
                final StringBuilder fullExtended = new StringBuilder(fullBase);
                for (int x = 1; x <= 10_000; x++) {
                    fullExtended.append(x).append("\tnull\n");
                }
                final String fullExpected1 = sortedRows(fullExtended);
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(full, context).getRecordCursorFactory()) {
                    for (int i = 0; i < 2; i++) {
                        final StringSink actual = new StringSink();
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            CursorPrinter.println(cursor, factory.getMetadata(), actual);
                        }
                        // the unmatched build rows come in an order of the build's own
                        TestUtils.assertEquals(i == 0 ? fullExpected0 : fullExpected1, sortedRows(actual));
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
                final StringBuilder expectedAllSb = new StringBuilder("id\tc\tid1\n");
                final StringBuilder expectedIntSb = new StringBuilder("id\tc\tid1\n");
                for (int tid = 1; tid <= 8; tid++) {
                    final int j = tid % 4;
                    if (j != 0) {
                        final int c = j * 100;
                        for (int yid = c; yid <= 1_000_000; yid += 401) {
                            expectedAllSb.append(tid).append('\t').append(c).append('\t').append(yid).append('\n');
                            if (yid <= 950_400) {
                                expectedIntSb.append(tid).append('\t').append(c).append('\t').append(yid).append('\n');
                            }
                        }
                    }
                }
                final String expectedAll = expectedAllSb.toString();
                final String expectedAllSorted = sortedRows(expectedAll);
                final String expectedIntervalSorted = sortedRows(expectedIntSb);
                for (long limit : new long[]{0, 1L << 30}) {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                    assertParallelBatchUnordered(compiler, context, all, expectedAll);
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
                    TestUtils.assertEquals(all, expectedAllSorted, sortedRows(actual));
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
                TestUtils.assertEquals(interval, expectedIntervalSorted, sortedRows(actualInterval));
                Assert.assertEquals(950_400, yRows.get());
                Assert.assertTrue("no worker held interval y", intervalHold.isHeld());
                Assert.assertFalse("w did not start while a worker held interval y", intervalHold.isGuardFired());
                final long atIntervalW = yRowsAtW.get();
                Assert.assertTrue("w started at interval y row " + atIntervalW, atIntervalW > 0 && atIntervalW <= BatchRuntime.BATCH_ROW_COUNT);

                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 50L << 20);
                yRows.set(0);
                yRowsAtW.set(-1);
                TestUtils.assertEquals(interval, expectedIntervalSorted, sortedRows(printRows(compiler, context, interval, QueryEngine.BATCH)));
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
            final List<int[]> tu = new ArrayList<>();
            for (int id = 1; id <= 2_000; id++) {
                final int k = id % 6;
                if (k < 5) {
                    final int v1 = k == 0 ? 50 : k * 10;
                    tu.add(new int[]{id, v1});
                    tu.add(new int[]{id, v1 + 50});
                }
            }
            // 1. three probes in the drivers of t's filtered scan
            final StringBuilder q1 = new StringBuilder("id\tv\tc\tv1\n");
            for (int id = 1_951; id <= 2_000; id++) {
                final int k = id % 6;
                if (k < 5) {
                    final int v1 = k == 0 ? 50 : k * 10;
                    final int j = id % 4;
                    final int wStart = j == 0 ? 4 : j;
                    final int sStart = j == 0 ? 4 : j;
                    for (int uv : new int[]{v1, v1 + 50}) {
                        for (int wx = wStart; wx <= 700; wx += 4) {
                            final long wc = wx * 100L;
                            for (int sv = sStart; sv <= 300; sv += 4) {
                                q1.append(id).append('\t').append(uv).append('\t').append(wc).append('\t').append(sv).append('\n');
                            }
                        }
                    }
                }
            }
            assertPlanningFailuresFreeWhatTheyBuiltBatch(engine, compiler, context,
                    "SELECT t.id, u.v, w.c, s.v FROM t JOIN u ON t.k = u.k JOIN w ON t.j = w.j JOIN s ON t.j = s.j WHERE t.id > 1_950",
                    q1, false);
            // 2. probe + FULL block join
            final int[] wSubLo = new int[300];
            for (int x = 1; x <= 300; x++) {
                wSubLo[x - 1] = x * 7 - 300;
            }
            final boolean[] wSubMatched = new boolean[300];
            final StringBuilder q2 = new StringBuilder("id\tv\tlo\n");
            for (int[] row : tu) {
                boolean matched = false;
                for (int wi = 0; wi < wSubLo.length; wi++) {
                    if (row[0] >= wSubLo[wi] && row[0] < wSubLo[wi] + 3) {
                        q2.append(row[0]).append('\t').append(row[1]).append('\t').append(wSubLo[wi]).append('\n');
                        wSubMatched[wi] = true;
                        matched = true;
                    }
                }
                if (!matched) {
                    q2.append(row[0]).append('\t').append(row[1]).append("\tnull\n");
                }
            }
            for (int wi = 0; wi < wSubLo.length; wi++) {
                if (!wSubMatched[wi]) {
                    q2.append("null\tnull\t").append(wSubLo[wi]).append('\n');
                }
            }
            assertPlanningFailuresFreeWhatTheyBuiltBatch(engine, compiler, context,
                    "SELECT t.id, u.v, w.lo FROM t JOIN u ON t.k = u.k FULL JOIN (SELECT (x * 7 - 300)::INT lo FROM long_sequence(300)) w ON " + window,
                    q2, false);
            // 3. ASOF of filtered table after probe, then probe
            final StringBuilder q3 = new StringBuilder("id\tv\tv1\tc\n");
            for (int[] row : tu) {
                final int tid = row[0];
                final int j = tid % 4;
                final int sMax = Math.min(300, 1 + (2 * (tid - 1)) / 3);
                final int sv = sMax - ((sMax % 4 - j + 4) % 4);
                final String svStr = sv >= 3 ? Integer.toString(sv) : "null";
                for (int wx = j == 0 ? 4 : j; wx <= 700; wx += 4) {
                    q3.append(tid).append('\t').append(row[1]).append('\t').append(svStr).append('\t').append(wx * 100L).append('\n');
                }
            }
            assertPlanningFailuresFreeWhatTheyBuiltBatch(engine, compiler, context,
                    "SELECT t.id, u.v, s.v, w.c FROM t JOIN u ON t.k = u.k ASOF JOIN (s WHERE v > 2) s ON (j) JOIN w ON t.j = w.j",
                    q3, false);
            // 4. RIGHT block join over filtered table + filter of joined rows
            final StringBuilder q4 = new StringBuilder("id\tv\tc\n");
            for (int x = 4; x <= 700; x++) {
                final int lo = (x / 2) * 7 - 300;
                final long c = x * 100L;
                boolean matched = false;
                for (int[] row : tu) {
                    if (row[0] >= lo && row[0] < lo + 3) {
                        matched = true;
                        if (c > row[0]) {
                            q4.append(row[0]).append('\t').append(row[1]).append('\t').append(c).append('\n');
                        }
                    }
                }
                if (!matched) {
                    q4.append("null\tnull\t").append(c).append('\n');
                }
            }
            assertPlanningFailuresFreeWhatTheyBuiltBatch(engine, compiler, context,
                    "SELECT t.id, u.v, w.c FROM t JOIN u ON t.k = u.k RIGHT JOIN (SELECT * FROM w WHERE c > 300) w ON " + window
                            + " WHERE t.id IS NULL OR w.c > t.id",
                    q4, false);
            // 5. serial SPLICE then fan-out to probes + lpad projection
            final long[] tFiltTs = new long[1_995];
            for (int i = 0; i < 1_995; i++) {
                tFiltTs[i] = (i + 5L) * 60_000_000L;
            }
            final long[] sFiltTs = new long[298];
            for (int i = 0; i < 298; i++) {
                sFiltTs[i] = (i + 2L) * 90_000_000L;
            }
            final StringBuilder q5 = new StringBuilder("id\tv\tc\tv1\tp\n");
            for (int[] pair : spliceJoinPairs(tFiltTs, null, sFiltTs, null)) {
                if (pair[0] < 0) {
                    continue;
                }
                final int tid = pair[0] + 6;
                final int k = tid % 6;
                if (k >= 5) {
                    continue;
                }
                final int j = tid % 4;
                final String svStr = pair[1] >= 0 ? Integer.toString(pair[1] + 3) : "null";
                final int v1 = k == 0 ? 50 : k * 10;
                final String padded = lpad(Integer.toString(tid), 9, '0');
                for (int wx = j == 0 ? 4 : j; wx <= 700; wx += 4) {
                    final long wc = wx * 100L;
                    q5.append(tid).append('\t').append(svStr).append('\t').append(wc).append('\t').append(v1).append('\t').append(padded).append('\n');
                    q5.append(tid).append('\t').append(svStr).append('\t').append(wc).append('\t').append(v1 + 50).append('\t').append(padded).append('\n');
                }
            }
            assertPlanningFailuresFreeWhatTheyBuiltBatch(engine, compiler, context,
                    "SELECT t.id, s.v, w.c, u.v, lpad(t.id::VARCHAR, 9, '0') p FROM (t WHERE id > 5) t SPLICE JOIN (s WHERE v > 2) s"
                            + " JOIN w ON t.j = w.j JOIN u ON t.k = u.k",
                    q5, false);
            // 6. sort over probes
            final StringBuilder q6 = new StringBuilder("id\tv\tc\n");
            for (int uv = 100; uv >= 10; uv -= 10) {
                final int uk = (uv / 10) % 5;
                for (int tid = 1; tid <= 2_000; tid++) {
                    if (tid % 6 == uk) {
                        final int j = tid % 4;
                        for (int wx = j == 0 ? 4 : j; wx <= 700; wx += 4) {
                            q6.append(tid).append('\t').append(uv).append('\t').append(wx * 100L).append('\n');
                        }
                    }
                }
            }
            assertPlanningFailuresFreeWhatTheyBuiltBatch(engine, compiler, context,
                    "SELECT t.id, u.v, w.c FROM t JOIN u ON t.k = u.k JOIN w ON t.j = w.j ORDER BY u.v DESC, t.id, w.c",
                    q6, true);
            // 7. filter over limit of probes
            final StringBuilder q7 = new StringBuilder("id\tv\n");
            for (int[] row : tu) {
                if (row[1] > 20) {
                    q7.append(row[0]).append('\t').append(row[1]).append('\n');
                }
            }
            assertPlanningFailuresFreeWhatTheyBuiltBatch(engine, compiler, context,
                    "SELECT * FROM (SELECT t.id, u.v FROM t JOIN u ON t.k = u.k LIMIT 1_000_000) WHERE v > 20",
                    q7, false);
            // 8. global count & 9. grouped sum
            final long[] sumByK = new long[5];
            long totalTuw = 0;
            for (int[] row : tu) {
                totalTuw += 175L;
                sumByK[row[0] % 6] += 175L * row[1];
            }
            assertPlanningFailuresFreeWhatTheyBuiltBatch(engine, compiler, context,
                    "SELECT count() FROM t JOIN u ON t.k = u.k JOIN w ON t.j = w.j",
                    "count\n" + totalTuw + "\n", true);
            final StringBuilder q9 = new StringBuilder("k\ts\n");
            for (int k = 0; k < 5; k++) {
                q9.append(k).append('\t').append(sumByK[k]).append('\n');
            }
            assertPlanningFailuresFreeWhatTheyBuiltBatch(engine, compiler, context,
                    "SELECT t.k, sum(u.v) s FROM t JOIN u ON t.k = u.k JOIN w ON t.j = w.j GROUP BY t.k ORDER BY t.k",
                    q9, true);
            // 10. serial RIGHT + OUTER CROSS + filter
            assertPlanningFailuresFreeWhatTheyBuiltBatch(engine, compiler, context,
                    "SELECT a.x ax, b.x bx, c.x cx FROM a, b RIGHT JOIN c ON c.x = a.x WHERE c.x + b.x > 2 ORDER BY cx, ax, bx",
                    "ax\tbx\tcx\n1\t3\t1\n2\t1\t2\n2\t3\t2\n", true);
            // 11. serial UNNEST of computed symbol + filter
            final StringBuilder q11 = new StringBuilder("id\ts\tx\n");
            for (int tid = 4; tid <= 2_000; tid++) {
                q11.append(tid).append('\t').append(tid % 3).append('\t').append(formatDouble(tid)).append('\n');
            }
            assertPlanningFailuresFreeWhatTheyBuiltBatch(engine, compiler, context,
                    "SELECT t.id, t.s, e.x FROM (SELECT id, (id % 3)::STRING::SYMBOL s FROM t) t, UNNEST(ARRAY[t.id::DOUBLE, -t.id::DOUBLE]) e(x) WHERE e.x > 3",
                    q11, false);
            // 12-14. HORIZON JOIN over m & q
            final StringBuilder q12 = new StringBuilder("id\toffset\tid1\n");
            final StringBuilder q13 = new StringBuilder("id\toffset\tid1\n");
            final StringBuilder q14 = new StringBuilder("id\toffset\tid1\n");
            for (int mi = 1; mi <= 10_000; mi++) {
                final int mk = mi % 5;
                for (int offSec : new int[]{-5, 0, 5}) {
                    final int targetSec = (mi - 1) + offSec;
                    final int qid;
                    if (targetSec < 0) {
                        qid = 0;
                    } else {
                        final int qMax = Math.min(3_000, 1 + targetSec / 3);
                        qid = qMax - ((qMax % 5 - mk + 5) % 5);
                    }
                    final long offUs = offSec * 1_000_000L;
                    q12.append(mi).append('\t').append(offUs).append('\t').append(qid >= 1 ? Integer.toString(qid) : "null").append('\n');
                    if (offSec >= 0) {
                        q13.append(mi).append('\t').append(offUs).append('\t').append(qid >= 4 ? Integer.toString(qid) : "null").append('\n');
                    }
                    if (offSec == 0) {
                        q14.append(mi).append('\t').append(offUs).append('\t').append(qid >= 4 ? Integer.toString(qid) : "null").append('\n');
                    }
                }
            }
            assertPlanningFailuresFreeWhatTheyBuiltBatch(engine, compiler, context,
                    "SELECT m.id, h.offset, q.id FROM m HORIZON JOIN q ON (k) LIST (-5s, 0s, 5s) AS h", q12, true);
            assertPlanningFailuresFreeWhatTheyBuiltBatch(engine, compiler, context,
                    "SELECT m.id, h.offset, q.id FROM m HORIZON JOIN (q WHERE id > 3) q ON (k) LIST (0s, 5s) AS h", q13, true);
            assertPlanningFailuresFreeWhatTheyBuiltBatch(engine, compiler, context,
                    "SELECT m.id, h.offset, q.id FROM m HORIZON JOIN (q WHERE id > (SELECT min(id) + 2 FROM q)) q ON (k) LIST (0s) AS h", q14, true);
            // 15. HORIZON on one driver over t & s
            final StringBuilder q15 = new StringBuilder("id\toffset\tv\n");
            for (int tid = 1; tid <= 2_000; tid++) {
                final int tj = tid % 4;
                for (int offSec : new int[]{0, 5}) {
                    final int targetSec = (tid - 1) * 60 + offSec;
                    final int sMax = Math.min(300, 1 + targetSec / 90);
                    final int sv = sMax - ((sMax % 4 - tj + 4) % 4);
                    q15.append(tid).append('\t').append(offSec * 1_000_000L).append('\t').append(sv >= 1 ? Integer.toString(sv) : "null").append('\n');
                }
            }
            assertPlanningFailuresFreeWhatTheyBuiltBatch(engine, compiler, context,
                    "SELECT t.id, h.offset, s.v FROM t HORIZON JOIN s ON (j) LIST (0s, 5s) AS h", q15, true);
            // 16. WINDOW JOIN (default INCLUDE PREVAILING) over m & q
            final StringBuilder q16 = new StringBuilder("id\ts\n");
            for (int mi = 1; mi <= 10_000; mi++) {
                final int mk = mi % 5;
                final int mSec = mi - 1;
                final int loSec = mSec - 1;
                final int hiSec = mSec + 1;
                final int qMin = loSec <= 0 ? 1 : 1 + (loSec + 2) / 3;
                final int qMax = Math.min(3_000, 1 + hiSec / 3);
                long sum = 0;
                boolean hasAny = false;
                boolean hasAtLo = false;
                for (int qid = qMin + ((mk - qMin % 5 + 5) % 5); qid <= qMax; qid += 5) {
                    sum += qid;
                    hasAny = true;
                    if (3 * (qid - 1) == loSec) {
                        hasAtLo = true;
                    }
                }
                if (!hasAtLo && loSec > 0) {
                    final int qPrevMax = Math.min(3_000, 1 + (loSec - 1) / 3);
                    final int prev = qPrevMax - ((qPrevMax % 5 - mk + 5) % 5);
                    if (prev >= 1) {
                        sum += prev;
                        hasAny = true;
                    }
                }
                q16.append(mi).append('\t').append(hasAny ? Long.toString(sum) : "null").append('\n');
            }
            assertPlanningFailuresFreeWhatTheyBuiltBatch(engine, compiler, context,
                    "SELECT m.id, sum(q.id) s FROM m WINDOW JOIN q ON (k) RANGE BETWEEN 1 second PRECEDING AND 1 second FOLLOWING",
                    q16, true);
            // 17. WINDOW JOIN (default INCLUDE PREVAILING) over t & s
            final StringBuilder q17 = new StringBuilder("id\tsv\n");
            for (int tid = 1; tid <= 2_000; tid++) {
                final int tj = tid % 4;
                final int tSec = (tid - 1) * 60;
                final int loSec = tSec - 60;
                final int hiSec = tSec + 60;
                final int sMin = loSec <= 0 ? 1 : 1 + (loSec + 89) / 90;
                final int sMax = Math.min(300, 1 + hiSec / 90);
                long sum = 0;
                boolean hasAny = false;
                boolean hasAtLo = false;
                for (int sv = sMin + ((tj - sMin % 4 + 4) % 4); sv <= sMax; sv += 4) {
                    sum += sv;
                    hasAny = true;
                    if (90 * (sv - 1) == loSec) {
                        hasAtLo = true;
                    }
                }
                if (!hasAtLo && loSec > 0) {
                    final int sPrevMax = Math.min(300, 1 + (loSec - 1) / 90);
                    final int prev = sPrevMax - ((sPrevMax % 4 - tj + 4) % 4);
                    if (prev >= 1) {
                        sum += prev;
                        hasAny = true;
                    }
                }
                q17.append(tid).append('\t').append(hasAny ? Long.toString(sum) : "null").append('\n');
            }
            assertPlanningFailuresFreeWhatTheyBuiltBatch(engine, compiler, context,
                    "SELECT t.id, sum(s.v) sv FROM t WINDOW JOIN s ON (j) RANGE BETWEEN 1 minute PRECEDING AND 1 minute FOLLOWING",
                    q17, true);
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
                final StringBuilder eqExp = new StringBuilder("id\tx\tn\n");
                final StringBuilder rangeExp = new StringBuilder("id\tx\tn\n");
                for (int id = 1; id <= 2_000; id++) {
                    for (int x : new int[]{id, id + 1}) {
                        if (x % 2 != 0) {
                            continue;
                        }
                        final String xs = formatDouble(x);
                        if (x % 3 == 0 && x / 3 <= 700) {
                            eqExp.append(id).append('\t').append(xs).append('\t').append(x / 3).append('\n');
                            rangeExp.append(id).append('\t').append(xs).append('\t').append(x / 3).append('\n');
                        } else if ((x - 1) % 3 == 0 && (x - 1) / 3 >= 1 && (x - 1) / 3 <= 700) {
                            rangeExp.append(id).append('\t').append(xs).append('\t').append((x - 1) / 3).append('\n');
                        }
                    }
                }
                final String[] expectedPools = {eqExp.toString(), rangeExp.toString()};
                final String[][] joins = {
                        {"w.c = e.x::INT", "Hash Join"},
                        {"w.c BETWEEN e.x::INT - 1 AND e.x::INT", "Cross Join"}
                };
                for (int ji = 0; ji < joins.length; ji++) {
                    final String[] join = joins[ji];
                    final String sql = "SELECT t.id, e.x, w.n FROM t, UNNEST(ARRAY[t.id::DOUBLE, (t.id + 1)::DOUBLE]) e(x)"
                            + " JOIN w ON " + join[0] + " WHERE serial_id(e.x::LONG) % 2 = 0";
                    final String plan = explainBatch(compiler, context, sql);
                    Assert.assertEquals(plan, 1, countPlanLines(plan, "Unnest", 4));
                    Assert.assertEquals(plan, 1, countPlanLines(plan, "Filter", 1));
                    TestUtils.assertContains(plan, "filter: serial_id(e.x::LONG) % 2 = 0");
                    Assert.assertEquals(plan, 1, countPlanLines(plan, join[1], 4));
                    Assert.assertEquals(plan, 2, countPlanLines(plan, "Ordered Gather", 1));
                    assertParallelBatchUnordered(compiler, context, sql, expectedPools[ji]);
                    assertParallelBatchLimited(compiler, context, sql + " LIMIT 7", expectedPools[ji], 7);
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
                assertParallelBatchOrdered(compiler, context, sql, step[2]);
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
            execute("CREATE TABLE dst_batch AS (SELECT x id, (x % 5)::INT k, ('i' || x)::SYMBOL s, 0L v, timestamp_sequence('2024-01-01', 10_000_000) ts"
                    + " FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY DAY WAL");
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
            assertBatch("SELECT count() n, sum(v) total, count_distinct(v) d FROM dst_batch WHERE v <> 0",
                    "n\ttotal\td\n2332\t4330\t3\n", null);
            final long t0 = parseMicros("2024-01-01T00:00:00.000000Z");
            final StringBuilder allExpected = new StringBuilder("id\tk\ts\tv\tts\n");
            for (int id = 1; id <= 5_000; id++) {
                final long v = (id % 5 == 3 ? 1L : 0L) + (id > 5 && id % 3 == 2 ? 2L : 0L);
                allExpected.append(id).append('\t').append(id % 5).append("\ti").append(id).append('\t')
                        .append(v).append('\t').append(formatTimestamp(t0 + (id - 1L) * 10_000_000L)).append('\n');
            }
            assertBatch("SELECT id, k, s, v, ts FROM dst_batch", allExpected.toString(), "ts");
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
                final StringBuilder exp0 = new StringBuilder("id\tc\n");
                final StringBuilder exp1 = new StringBuilder("id\tc\tx\n");
                for (int c = 1; c <= 700; c++) {
                    exp0.append("null\t").append(c).append('\n');
                    for (int x = 1; x <= 3; x++) {
                        exp1.append("null\t").append(c).append('\t').append(x).append('\n');
                    }
                }
                final StringBuilder exp2 = new StringBuilder("id\tv\n");
                final StringBuilder exp3 = new StringBuilder("id\tv\tc\n");
                for (int x = 1; x <= 10; x++) {
                    exp2.append("null\t").append(x * 10).append('\n');
                    exp3.append("null\t").append(x * 10).append("\tnull\n");
                }
                for (int c = 1; c <= 700; c++) {
                    exp3.append("null\tnull\t").append(c).append('\n');
                }
                final String window = "t.id >= w.lo AND t.id < w.lo + 3";
                // {chain, rows of the result, expected rows}
                final Object[][] chains = {
                        {"SELECT t.id, w.c FROM t JOIN e ON t.k = e.k FULL JOIN w ON " + window, 700, exp0.toString()},
                        {"SELECT t.id, w.c, v.x FROM t JOIN e ON t.k = e.k FULL JOIN w ON " + window + " CROSS JOIN v", 2_100, exp1.toString()},
                        {"SELECT t.id, u.v FROM t JOIN e ON t.k = e.k FULL JOIN u ON t.k = u.k", 10, exp2.toString()},
                        {"SELECT t.id, u.v, w.c FROM t JOIN e ON t.k = e.k FULL JOIN u ON t.k = u.k FULL JOIN w ON " + window, 710, exp3.toString()},
                        {"SELECT t.id, w.c FROM t FULL JOIN (SELECT lo, see_w(c) c FROM w) w ON " + window + " JOIN e ON w.lo = e.k", 0, "id\tc\n"},
                        {"SELECT t.id, u.v FROM t FULL JOIN u ON t.k = u.k JOIN e ON u.k = e.k", 0, "id\tv\n"}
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
                    TestUtils.assertEquals(sql, sortedRows((String) chain[2]), sortedRows(batch));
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
                final StringBuilder expLeft = new StringBuilder("id\tv\tc\tv1\n");
                final StringBuilder expInner = new StringBuilder("id\tv\tc\tv1\n");
                final StringBuilder expAsof = new StringBuilder("id\tv\tv1\tc\n");
                final StringBuilder expSymbols = new StringBuilder("id\tks\tv\n");
                for (int tid = 1; tid <= 2_000; tid++) {
                    final int k = tid % 6;
                    if (k >= 5) {
                        continue;
                    }
                    final int v1 = k == 0 ? 50 : k * 10;
                    final int j = tid % 4;
                    final String wcStr = j != 0 ? Integer.toString(j * 100) : "null";
                    final int sMax = Math.min(300, 1 + (2 * (tid - 1)) / 3);
                    final int asofSv = sMax - ((sMax % 4 - j + 4) % 4);
                    final String asofSvStr = asofSv >= 1 ? Integer.toString(asofSv) : "null";
                    for (int uv : new int[]{v1, v1 + 50}) {
                        expSymbols.append(tid).append('\t').append(k % 3).append('\t').append(uv).append('\n');
                        for (int sv = j == 0 ? 4 : j; sv <= 300; sv += 4) {
                            expLeft.append(tid).append('\t').append(uv).append('\t').append(wcStr).append('\t').append(sv).append('\n');
                            if (j != 0) {
                                expInner.append(tid).append('\t').append(uv).append('\t').append(j * 100).append('\t').append(sv).append('\n');
                            }
                        }
                        if (j != 0) {
                            expAsof.append(tid).append('\t').append(uv).append('\t').append(asofSvStr).append('\t').append(j * 100).append('\n');
                        }
                    }
                }
                final String left = "SELECT t.id, u.v, w.c, s.v FROM t JOIN u ON t.k = u.k LEFT JOIN w ON t.j = w.j AND serial_id(w.c + t.id) > 0"
                        + " JOIN s ON t.j = s.j";
                String plan = explainBatch(compiler, context, left);
                assertParallelBatchUnordered(compiler, context, left, expLeft);
                Assert.assertEquals(plan, 2, countPlanLines(plan, "Hash Join", 4));
                Assert.assertEquals(plan, 1, countPlanLines(plan, "Hash Left Join", 1));
                Assert.assertEquals(plan, 2, countPlanLines(plan, "Ordered Gather", 1));
                TestUtils.assertContains(plan, "runs on one driver as it evaluates an ON condition that cannot run in parallel");
                final String inner = "SELECT t.id, u.v, w.c, s.v FROM t JOIN u ON t.k = u.k JOIN w ON t.j = w.j AND serial_id(w.c + t.id) > 0"
                        + " JOIN s ON t.j = s.j";
                plan = explainBatch(compiler, context, inner);
                assertParallelBatchUnordered(compiler, context, inner, expInner);
                Assert.assertEquals(plan, 3, countPlanLines(plan, "Hash Join", 4));
                Assert.assertEquals(plan, 1, countPlanLines(plan, "Filter", 1));
                TestUtils.assertContains(plan, "runs on one driver as it applies a filter that cannot run in parallel");
                // each driver of a SPLICE of two tables filters and joins the rows of a range of time, and the hash steps
                // after it run in the same drivers
                final IntList tMod3Ids = new IntList();
                final LongList tMod3Ts = new LongList();
                for (int tid = 1; tid <= 2_000; tid++) {
                    if (tid % 3 != 0) {
                        tMod3Ids.add(tid);
                        tMod3Ts.add((tid - 1L) * 60_000_000L);
                    }
                }
                final long[] tSpliceTs = new long[tMod3Ts.size()];
                for (int i = 0; i < tSpliceTs.length; i++) {
                    tSpliceTs[i] = tMod3Ts.getQuick(i);
                }
                final long[] sEvenTs = new long[150];
                for (int i = 0; i < 150; i++) {
                    sEvenTs[i] = (2L * i + 1L) * 90_000_000L;
                }
                final StringBuilder expSplice = new StringBuilder("id\tv\tc\tv1\n");
                for (int[] pair : spliceJoinPairs(tSpliceTs, null, sEvenTs, null)) {
                    if (pair[0] < 0) {
                        continue;
                    }
                    final int tid = tMod3Ids.getQuick(pair[0]);
                    final int k = tid % 6;
                    final int j = tid % 4;
                    if (k < 5 && j != 0) {
                        final int v1 = k == 0 ? 50 : k * 10;
                        final String svStr = pair[1] >= 0 ? Integer.toString((pair[1] + 1) * 2) : "null";
                        expSplice.append(tid).append('\t').append(svStr).append('\t').append(j * 100).append('\t').append(v1).append('\n');
                        expSplice.append(tid).append('\t').append(svStr).append('\t').append(j * 100).append('\t').append(v1 + 50).append('\n');
                    }
                }
                final String splice = "SELECT t.id, s.v, w.c, u.v FROM (t WHERE id % 3 <> 0) t SPLICE JOIN (s WHERE v % 2 = 0) s"
                        + " JOIN w ON t.j = w.j JOIN u ON t.k = u.k";
                plan = explainBatch(compiler, context, splice);
                assertParallelBatchUnordered(compiler, context, splice, expSplice);
                Assert.assertEquals(plan, 2, countPlanLines(plan, "Hash Join", 4));
                Assert.assertEquals(plan, 1, countPlanLines(plan, "Splice Join", 4));
                Assert.assertEquals(plan, 1, countPlanLines(plan, "Ordered Gather", 1));
                // non-table inputs collect into Splice Build and join time ranges in parallel, and the hash steps after run in four
                final long[] sDupTs = new long[600];
                for (int i = 0; i < 300; i++) {
                    sDupTs[2 * i] = i * 90_000_000L;
                    sDupTs[2 * i + 1] = i * 90_000_000L;
                }
                final StringBuilder expSpliceRows = new StringBuilder("id\tv\tc\tv1\n");
                for (int[] pair : spliceJoinPairs(tSpliceTs, null, sDupTs, null)) {
                    if (pair[0] < 0) {
                        continue;
                    }
                    final int tid = tMod3Ids.getQuick(pair[0]);
                    final int k = tid % 6;
                    final int j = tid % 4;
                    if (k < 5 && j != 0) {
                        final int v1 = k == 0 ? 50 : k * 10;
                        final String svStr = pair[1] >= 0 ? Integer.toString(pair[1] / 2 + 1) : "null";
                        expSpliceRows.append(tid).append('\t').append(svStr).append('\t').append(j * 100).append('\t').append(v1).append('\n');
                        expSpliceRows.append(tid).append('\t').append(svStr).append('\t').append(j * 100).append('\t').append(v1 + 50).append('\n');
                    }
                }
                final String spliceOfRows = "SELECT t.id, s.v, w.c, u.v FROM (t WHERE id % 3 <> 0) t"
                        + " SPLICE JOIN ((SELECT * FROM (s UNION ALL s) ORDER BY ts) TIMESTAMP(ts)) s JOIN w ON t.j = w.j JOIN u ON t.k = u.k";
                plan = explainBatch(compiler, context, spliceOfRows);
                assertParallelBatchUnordered(compiler, context, spliceOfRows, expSpliceRows);
                Assert.assertEquals(plan, 2, countPlanLines(plan, "Hash Join", 4));
                Assert.assertEquals(plan, 1, countPlanLines(plan, "Splice Join", 4));
                Assert.assertEquals(plan, 1, countPlanLines(plan, "Splice Build", 4));
                TestUtils.assertContains(plan, "joins time ranges in parallel");
                // a brief LIMIT keeps non-table SPLICE streaming on one driver without materializing the subquery
                final String briefSplice = spliceOfRows + " LIMIT 10";
                plan = explainBatch(compiler, context, briefSplice);
                assertParallelBatchLimited(compiler, context, briefSplice, expSpliceRows, 10);
                Assert.assertEquals(plan, 1, countPlanLines(plan, "Splice Join", 1));
                TestUtils.assertContains(plan, "runs on one driver as it advances both inputs in timestamp order");
                // an ASOF step over a derived right input runs in the drivers of the step before it, over a build whose
                // drivers collect the rows that the UNION ALL merges on one
                final String asof = "SELECT t.id, u.v, s.v, w.c FROM t JOIN u ON t.k = u.k"
                        + " ASOF JOIN ((SELECT * FROM (s UNION ALL s) ORDER BY ts) TIMESTAMP(ts)) s ON (j) JOIN w ON t.j = w.j";
                plan = explainBatch(compiler, context, asof);
                assertParallelBatchUnordered(compiler, context, asof, expAsof);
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
                assertParallelBatchUnordered(compiler, context, symbols, expSymbols);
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
            // Pin w as the build side so this test exercises cancelling the in-flight build of w rather than building smaller t
            final String sql = "SELECT /*+ leading(t w y) */ t.id, w.c, y.id FROM (SELECT * FROM t WHERE id > 0) t JOIN (SELECT * FROM w WHERE see_w(j) >= 0) w ON t.j = w.j"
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
                    final BitSet seen = new BitSet(2_000_000);
                    long rowCount = 0;
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        final Record rec = cursor.getRecord();
                        while (cursor.hasNext()) {
                            final int tid = rec.getInt(0);
                            final long wc = rec.getLong(1);
                            final long yid = rec.getLong(2);
                            Assert.assertTrue(yid >= 1 && yid <= 1_000_000);
                            final long expectedC = yid % 401;
                            Assert.assertTrue(expectedC >= 1);
                            Assert.assertEquals(expectedC, wc);
                            final int j = (int) (expectedC % 4);
                            final int t1 = j == 0 ? 4 : j;
                            Assert.assertTrue(tid == t1 || tid == t1 + 4);
                            final int bit = (int) (2L * (yid - 1) + (tid == t1 ? 0 : 1));
                            Assert.assertFalse("duplicate row", seen.get(bit));
                            seen.set(bit);
                            rowCount++;
                        }
                    }
                    Assert.assertEquals(2L * (1_000_000 - 1_000_000 / 401), rowCount);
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
            final StringBuilder exp0 = new StringBuilder("id\tv\tx\n");
            final StringBuilder exp1 = new StringBuilder("id\tv\tx\n");
            final StringBuilder exp2 = new StringBuilder("id\tv\tw\n");
            final StringBuilder exp3 = new StringBuilder("id\tv\tx\tn\n");
            for (int tid = 1; tid <= 2_000; tid++) {
                final int k = tid % 6;
                final int j = tid % 4;
                final String[] uvs = k < 5
                        ? new String[]{Integer.toString(k == 0 ? 50 : k * 10), Integer.toString((k == 0 ? 50 : k * 10) + 50)}
                        : new String[]{"null"};
                final int rMax = Math.min(900, 1 + (20 * (tid - 1)) / 33);
                final int rw = rMax - ((rMax % 7 - k + 7) % 7);
                final String rwStr = rw >= 1 ? Integer.toString(rw) : "null";
                final String posD = formatDouble(tid);
                final String negD = formatDouble(-tid);
                for (String uv : uvs) {
                    for (int vx = 1; vx <= 6; vx++) {
                        exp0.append(tid).append('\t').append(uv).append('\t').append(vx).append('\n');
                        if (vx > j) {
                            exp1.append(tid).append('\t').append(uv).append('\t').append(vx).append('\n');
                        }
                    }
                    exp2.append(tid).append('\t').append(uv).append('\t').append(rwStr).append('\n');
                    exp3.append(tid).append('\t').append(uv).append('\t').append(posD).append("\t1\n");
                    exp3.append(tid).append('\t').append(uv).append('\t').append(negD).append("\t2\n");
                }
            }
            final String[] expectedPools = {exp0.toString(), exp1.toString(), exp2.toString(), exp3.toString()};
            context.changePageFrameSizes(128, 128);
            try {
                for (int ci = 0; ci < chains.length; ci++) {
                    final String[] chain = chains[ci];
                    final String plan = explainBatch(compiler, context, chain[0]);
                    Assert.assertEquals(plan, 1, countPlanLines(plan, "Hash Left Join", 1));
                    Assert.assertEquals(plan, 1, countPlanLines(plan, chain[1], 4));
                    TestUtils.assertContains(plan, "restores input order");
                    assertParallelBatchUnordered(compiler, context, chain[0], expectedPools[ci]);
                    assertParallelBatchLimited(compiler, context, chain[0] + " LIMIT 6", expectedPools[ci], 6);
                    assertParallelBatchLimited(compiler, context, chain[0] + " LIMIT -6", expectedPools[ci], 6);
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
                // Build u map: k = 1 + x % 5 for x = 1..10
                final int[][] uByK = new int[6][];
                uByK[1] = new int[]{50, 100};
                uByK[2] = new int[]{10, 60};
                uByK[3] = new int[]{20, 70};
                uByK[4] = new int[]{30, 80};
                uByK[5] = new int[]{40, 90};
                final int[] wLo = new int[700];
                for (int x = 1; x <= 700; x++) {
                    wLo[x - 1] = (x / 2) * 7 - 300;
                }
                // t FULL JOIN w pairs: (tid or 0, wx or 0)
                final List<int[]> tFullW = new ArrayList<>();
                final boolean[] wMatchedT = new boolean[700];
                for (int tid = 1; tid <= 2_000; tid++) {
                    boolean matched = false;
                    for (int wi = 0; wi < 700; wi++) {
                        if (tid >= wLo[wi] && tid < wLo[wi] + 3) {
                            tFullW.add(new int[]{tid, wi + 1});
                            wMatchedT[wi] = true;
                            matched = true;
                        }
                    }
                    if (!matched) {
                        tFullW.add(new int[]{tid, 0});
                    }
                }
                for (int wi = 0; wi < 700; wi++) {
                    if (!wMatchedT[wi]) {
                        tFullW.add(new int[]{0, wi + 1});
                    }
                }
                // Ordered 0: t JOIN u FULL JOIN w JOIN y ON w.c = y.c
                final StringBuilder ord0 = new StringBuilder("id\ts\tv\tc\tws\te\n");
                long ord0Count = 0;
                final boolean[] wMatchedTu = new boolean[700];
                for (int tid = 1; tid <= 2_000; tid++) {
                    final int k = tid % 6;
                    if (k == 0) {
                        continue;
                    }
                    for (int wi = 0; wi < 700; wi++) {
                        if (tid >= wLo[wi] && tid < wLo[wi] + 3) {
                            wMatchedTu[wi] = true;
                            final int wx = wi + 1;
                            if (wx <= 49) {
                                final String ts = "k" + (tid % 4);
                                final String ws = "w" + (wx % 3);
                                for (int uv : uByK[k]) {
                                    ord0.append(tid).append('\t').append(ts).append('\t').append(uv).append('\t').append(wx).append('\t').append(ws).append('\t').append(wx).append('\n');
                                    ord0.append(tid).append('\t').append(ts).append('\t').append(uv).append('\t').append(wx).append('\t').append(ws).append('\t').append(wx + 50).append('\n');
                                    ord0Count += 2;
                                }
                            }
                        }
                    }
                }
                for (int wi = 0; wi < 700; wi++) {
                    if (!wMatchedTu[wi]) {
                        final int wx = wi + 1;
                        if (wx <= 49) {
                            final String ws = "w" + (wx % 3);
                            ord0.append("null\t\tnull\t").append(wx).append('\t').append(ws).append('\t').append(wx).append('\n');
                            ord0.append("null\t\tnull\t").append(wx).append('\t').append(ws).append('\t').append(wx + 50).append('\n');
                            ord0Count += 2;
                        }
                    }
                }
                // Ordered 1..5 from tFullW
                final StringBuilder ord1 = new StringBuilder("id\tc\te\n");
                final StringBuilder ord2 = new StringBuilder("id\tc\te\tv\n");
                final StringBuilder ord3 = new StringBuilder("id\tc\n");
                final StringBuilder ord4 = new StringBuilder("id\tc\tx\n");
                final StringBuilder ord5 = new StringBuilder("v\tws\n");
                final boolean[] uMatchedOrd2 = new boolean[10];
                for (int[] pair : tFullW) {
                    final int tid = pair[0];
                    final int wx = pair[1];
                    final String tidStr = tid == 0 ? "null" : Integer.toString(tid);
                    final String wxStr = wx == 0 ? "null" : Integer.toString(wx);
                    // ord1 & ord2
                    if (wx >= 1 && wx <= 49) {
                        for (int ye : new int[]{wx, wx + 50}) {
                            if (ye % 3 == 0) {
                                ord1.append(tidStr).append('\t').append(wx).append('\t').append(ye).append('\n');
                            }
                            boolean matchedU = false;
                            for (int ui = 0; ui < 10; ui++) {
                                final int uv = (ui + 1) * 10;
                                if (uv < ye) {
                                    ord2.append(tidStr).append('\t').append(wx).append('\t').append(ye).append('\t').append(uv).append('\n');
                                    uMatchedOrd2[ui] = true;
                                    matchedU = true;
                                }
                            }
                            if (!matchedU) {
                                ord2.append(tidStr).append('\t').append(wx).append('\t').append(ye).append("\tnull\n");
                            }
                        }
                    } else {
                        ord1.append(tidStr).append('\t').append(wxStr).append("\tnull\n");
                        ord2.append(tidStr).append('\t').append(wxStr).append("\tnull\tnull\n");
                    }
                    // ord3: t.id IS NULL OR w.c % 5 <> 0 (NULL % 5 <> 0 is true in QuestDB)
                    if (tid == 0 || wx == 0 || wx % 5 != 0) {
                        ord3.append(tidStr).append('\t').append(wxStr).append('\n');
                    }
                    // ord4: UNNEST(ARRAY[w.c::DOUBLE, -w.c::DOUBLE])
                    if (wx == 0) {
                        ord4.append(tidStr).append("\tnull\tnull\n").append(tidStr).append("\tnull\tnull\n");
                    } else {
                        ord4.append(tidStr).append('\t').append(wx).append('\t').append(formatDouble(wx)).append('\n');
                        ord4.append(tidStr).append('\t').append(wx).append('\t').append(formatDouble(-wx)).append('\n');
                    }
                    // ord5: concat(t.s, '-', w.c::VARCHAR) v, w.ws
                    final String tsStr = tid == 0 ? "" : ("k" + (tid % 4));
                    final String wcStr = wx == 0 ? "" : Integer.toString(wx);
                    final String wsStr = wx == 0 ? "" : ("w" + (wx % 3));
                    ord5.append(tsStr).append('-').append(wcStr).append('\t').append(wsStr).append('\n');
                }
                for (int ui = 0; ui < 10; ui++) {
                    if (!uMatchedOrd2[ui]) {
                        ord2.append("null\tnull\tnull\t").append((ui + 1) * 10).append('\n');
                    }
                }
                final String[] orderedPools = {ord0.toString(), ord1.toString(), ord2.toString(), ord3.toString(), ord4.toString(), ord5.toString()};
                for (int oi = 0; oi < ordered.length; oi++) {
                    final Object[] query = ordered[oi];
                    final String sql = (String) query[0];
                    final String plan = explainBatch(compiler, context, sql);
                    final String[] operations = (String[]) query[1];
                    for (int i = 0; i < operations.length; i++) {
                        Assert.assertEquals(plan, ((int[]) query[2])[i], countPlanLines(plan, operations[i], 4));
                    }
                    // the gather of the result, under the projection or above the projection the drivers run
                    Assert.assertEquals(plan, 1, plan.lines().filter(line -> line.contains("Ordered Gather") && line.endsWith(" 1 |")).count());
                    assertParallelBatchUnordered(compiler, context, sql, orderedPools[oi]);
                    assertParallelBatchLimited(compiler, context, sql + " LIMIT 11", orderedPools[oi], 11);
                    assertParallelBatchLimited(compiler, context, sql + " LIMIT -11", orderedPools[oi], 11);
                }
                // the scan's drivers count no rows that the drivers of the unmatched rows run as well
                assertParallelBatchOrdered(compiler, context, "SELECT count(*) " + chain, "count\n" + ord0Count + "\n");
                final StringBuilder h0 = new StringBuilder("id\tv\te\n");
                long h0n = 0, h0ids = 0, h0es = 0;
                final StringBuilder h1 = new StringBuilder("id\tv\te\n");
                long h1n = 0, h1ids = 0, h1es = 0;
                for (int tid = 1; tid <= 2_000; tid++) {
                    final int k = tid % 6;
                    if (k == 0) {
                        continue;
                    }
                    for (int uv : uByK[k]) {
                        for (int ye = 1; ye <= 100; ye++) {
                            if (ye % 7 == k) {
                                h0.append(tid).append('\t').append(uv).append('\t').append(ye).append('\n');
                                h0n++;
                                h0ids += tid;
                                h0es += ye;
                                if (ye > 50) {
                                    h1.append(tid).append('\t').append(uv).append('\t').append(ye).append('\n');
                                    h1n++;
                                    h1ids += tid;
                                    h1es += ye;
                                }
                            }
                        }
                    }
                }
                final String[] hashed = {
                        "SELECT t.id, u.v, y.e FROM t FULL JOIN u ON t.k = u.k JOIN y ON u.k = y.k",
                        "SELECT t.id, u.v, y.e FROM t RIGHT JOIN u ON t.k = u.k LEFT JOIN y ON u.k = y.k AND y.e > 50"
                };
                final String[] hashedExpected = {sortedRows(h0), sortedRows(h1)};
                final String[] hashedTotals = {
                        "n\tids\tes\n" + h0n + "\t" + h0ids + "\t" + h0es + "\n",
                        "n\tids\tes\n" + h1n + "\t" + h1ids + "\t" + h1es + "\n"
                };
                for (int hi = 0; hi < hashed.length; hi++) {
                    final String sql = hashed[hi];
                    final String plan = explainBatch(compiler, context, sql);
                    Assert.assertEquals(plan, 1, countPlanLines(plan, "Ordered Gather", 1));
                    TestUtils.assertEquals(sql, hashedExpected[hi], sortedRows(printRows(compiler, context, sql, QueryEngine.BATCH)));
                    final String totals = "SELECT count(*) n, sum(t.id) ids, sum(y.e) es " + sql.substring(sql.indexOf("FROM"));
                    assertParallelBatchOrdered(compiler, context, totals, hashedTotals[hi]);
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
                // {query, the operations on one driver, expected evaluated rows of w}
                final Object[][] bound = {
                        {"SELECT a.v, b.v FROM " + filteredW + " a JOIN s b ON a.k = b.k LIMIT 25", "Hash Join", 3},
                        {"SELECT a.v, e.x FROM " + filteredW + " a, UNNEST(ARRAY[a.v::DOUBLE, -a.v::DOUBLE]) e(x) LIMIT 10", "Unnest", 5},
                        {"SELECT a.v, c.v, b.v FROM " + filteredW + " a CROSS JOIN (u WHERE v < 3) b LEFT JOIN u c ON a.k = c.k LIMIT 2_100",
                                "Hash Left Join,Cross Join", 1}
                };
                final StringBuilder boundPool0 = new StringBuilder("v\tv1\n");
                for (int av = 1; av <= 3; av++) {
                    for (int sv = av; sv <= 30; sv += 3) {
                        boundPool0.append(av).append('\t').append(sv).append('\n');
                    }
                }
                final StringBuilder boundExp1 = new StringBuilder("v\tx\n");
                for (int av = 1; av <= 5; av++) {
                    boundExp1.append(av).append('\t').append(formatDouble(av)).append('\n');
                    boundExp1.append(av).append('\t').append(formatDouble(-av)).append('\n');
                }
                final StringBuilder boundPool2 = new StringBuilder("v\tv1\tv2\n");
                for (int bv = 1; bv <= 2; bv++) {
                    for (int cv = 1; cv <= 5_000; cv += 3) {
                        boundPool2.append("1\t").append(cv).append('\t').append(bv).append('\n');
                    }
                }
                final StringSink actual = new StringSink();
                for (int bi = 0; bi < bound.length; bi++) {
                    final String sql = (String) bound[bi][0];
                    final String plan = explainBatch(compiler, context, sql);
                    for (String operation : ((String) bound[bi][1]).split(",")) {
                        Assert.assertEquals(plan, 1, countPlanLines(plan, operation, 1));
                    }
                    TestUtils.assertContains(plan, note);
                    TestLatchedCounterFunctionFactory.reset(null);
                    actual.clear();
                    Assert.assertEquals(sql, 0, pollWalWaits(compiler, context, sql, actual));
                    Assert.assertEquals(sql, (int) bound[bi][2], TestLatchedCounterFunctionFactory.getCount());
                    if (bi == 0) {
                        assertBatchLimitFromPool(sql, boundPool0, 25, actual);
                    } else if (bi == 1) {
                        TestUtils.assertEquals(sql, boundExp1, actual);
                    } else {
                        assertBatchLimitFromPool(sql, boundPool2, 2_100, actual);
                    }
                }
                // an INNER step that builds the filtered input reads all of it whatever its consumer demands, and the drivers
                // of the other input run the steps
                final String built = "SELECT a.v, c.v, b.v FROM " + filteredW + " a CROSS JOIN (u WHERE v < 3) b JOIN u c ON a.k = c.k LIMIT 2_100";
                final String builtPlan = explainBatch(compiler, context, built);
                Assert.assertEquals(builtPlan, 1, countPlanLines(builtPlan, "Hash Join", 4));
                Assert.assertEquals(builtPlan, 1, countPlanLines(builtPlan, "Cross Join", 4));
                TestLatchedCounterFunctionFactory.reset(null);
                actual.clear();
                Assert.assertEquals(built, 0, pollWalWaits(compiler, context, built, actual));
                Assert.assertEquals(built, 5_000, TestLatchedCounterFunctionFactory.getCount());
                final String[] builtLines = actual.toString().split("\n");
                Assert.assertEquals(built, 2_101, builtLines.length);
                Assert.assertEquals(built, "v\tv1\tv2", builtLines[0]);
                final Set<String> builtSeen = new HashSet<>(2_100);
                for (int i = 1; i < builtLines.length; i++) {
                    Assert.assertTrue(built + " dup: " + builtLines[i], builtSeen.add(builtLines[i]));
                    final String[] cells = builtLines[i].split("\t");
                    final int av = Integer.parseInt(cells[0]);
                    final int cv = Integer.parseInt(cells[1]);
                    final int bv = Integer.parseInt(cells[2]);
                    Assert.assertTrue(av >= 1 && av <= 5_000 && cv >= 1 && cv <= 5_000 && av % 3 == cv % 3 && (bv == 1 || bv == 2));
                }
                final String aggregate = "SELECT count() FROM " + filteredW + " a CROSS JOIN (u WHERE v < 3) b";
                Assert.assertEquals(1, countPlanLines(explainBatch(compiler, context, aggregate), "Cross Join", 4));
                TestLatchedCounterFunctionFactory.reset(null);
                actual.clear();
                Assert.assertEquals(aggregate, 0, pollWalWaits(compiler, context, aggregate, actual));
                Assert.assertEquals(aggregate, 5_000, TestLatchedCounterFunctionFactory.getCount());
                TestUtils.assertEquals(aggregate, "count\n10000\n", actual);
                final String interval = "SELECT a.v, b.v FROM w a CROSS JOIN (u WHERE v < 3) b WHERE a.ts IN '1970-01-01' AND a.v % 7 = 0 LIMIT 10";
                final String plan = explainBatch(compiler, context, interval);
                Assert.assertEquals(plan, 1, countPlanLines(plan, "Cross Join", 4));
                Assert.assertEquals(plan, 1, countPlanLines(plan, "Interval Scan", 4));
                final StringBuilder intervalPool = new StringBuilder("v\tv1\n");
                for (int av = 7; av <= 5_000; av += 7) {
                    intervalPool.append(av).append("\t1\n").append(av).append("\t2\n");
                }
                assertParallelBatchLimited(compiler, context, interval, intervalPool, 10);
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
            final StringBuilder eqExpected = new StringBuilder("id\tv\tc\te\n");
            final StringBuilder rangeExpected = new StringBuilder("id\tv\tc\te\n");
            for (int tid = 1; tid <= 3_000; tid++) {
                final int k = tid % 6;
                final int j = tid % 4;
                if (k >= 5 || j == 0) {
                    continue;
                }
                final int v1 = k == 0 ? 50 : k * 10;
                final int wc = j * 100;
                for (int uv : new int[]{v1, v1 + 50}) {
                    for (int ye = j; ye <= 40; ye += 4) {
                        eqExpected.append(tid).append('\t').append(uv).append('\t').append(wc).append('\t').append(ye).append('\n');
                    }
                    if (j < 3) {
                        for (int ye = j + 1; ye <= 40; ye += 4) {
                            rangeExpected.append(tid).append('\t').append(uv).append('\t').append(wc).append('\t').append(ye).append('\n');
                        }
                    }
                }
            }
            final String eqPool = eqExpected.toString();
            final String rangePool = rangeExpected.toString();
            context.changePageFrameSizes(256, 256);
            try {
                for (int li = 0; li < lastSteps.length; li++) {
                    final String[] last = lastSteps[li];
                    final String sql = prefix + last[0];
                    final String plan = explainBatch(compiler, context, sql);
                    final boolean isHashJoin = last[1].equals("Hash Join");
                    Assert.assertEquals(plan, isHashJoin ? 3 : 2, countPlanLines(plan, "Hash Join", 4));
                    Assert.assertEquals(plan, isHashJoin ? 3 : 1, countPlanLines(plan, last[1], 4));
                    Assert.assertEquals(plan, 1, countPlanLines(plan, "Ordered Gather", 1));
                    final String pool = li < 3 ? eqPool : rangePool;
                    assertParallelBatchUnordered(compiler, context, sql, pool);
                    assertParallelBatchLimited(compiler, context, sql + " LIMIT 7", pool, 7);
                    assertParallelBatchLimited(compiler, context, sql + " LIMIT -7", pool, 7);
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
                            // the light join hashes the smaller master and probes with the slave
                            "SELECT a.i, b.y FROM t a RIGHT JOIN u b ON a.x = b.x",
                            "5\t10\n1\t10\n5\t20\n1\t20\n5\t30\n1\t30\n2\t40\n2\t50\n3\t60\n3\t70\nnull\t80\n",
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
            final String leftJoinPool = "i\ty\n" + cases[0][1];
            for (String[] c : cases) {
                final String header = c[0].contains("row_number") ? "i\ty\tn\n" : "i\ty\n";
                final String pool = c[0].contains("LIMIT") ? leftJoinPool : null;
                assertBatchJoinOrder(c[0], header + c[1], false, pool);
                assertBatchJoinOrder(c[0], header + c[2], true, pool);
            }
            assertBatchJoinUnordered("SELECT a.i, b.y FROM t a RIGHT JOIN u b ON a.x = b.x AND a.i + b.y <> 21",
                    "i\ty\n1\t10\n1\t30\n2\t40\n2\t50\n3\t60\n3\t70\n5\t10\n5\t20\n5\t30\nnull\t80\n", null);
            assertBatchJoinUnordered("SELECT a.i, b.y FROM t a FULL JOIN u b ON a.x = b.x AND a.s = b.s AND a.i + b.y <> 21",
                    "i\ty\n1\t10\n1\t30\n2\t40\n2\t50\n3\t60\n3\t70\n4\tnull\n5\t10\n5\t20\n5\t30\nnull\t80\n", null);
            final int[] tI = {1, 2, 3, 4, 5};
            final int[] tX = {1, 2, Numbers.INT_NULL, 9, 1};
            final int[] uY = {10, 20, 30, 40, 50, 60, 70, 80};
            final int[] uX = {1, 1, 1, 2, 2, Numbers.INT_NULL, Numbers.INT_NULL, 8};
            final String bindSql = "SELECT a.i, b.y FROM t a LEFT JOIN u b ON a.x = b.x AND b.y <> $1";
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            bindVariableService.clear();
            try (RecordCursorFactory factory = select(bindSql)) {
                for (long excluded : new long[]{20, 50, 0}) {
                    bindVariableService.setLong(0, excluded);
                    final StringBuilder expected = new StringBuilder("i\ty\n");
                    for (int ti = 0; ti < tI.length; ti++) {
                        boolean matched = false;
                        for (int ui = 0; ui < uY.length; ui++) {
                            if (tX[ti] == uX[ui] && uY[ui] != excluded) {
                                expected.append(tI[ti]).append('\t').append(uY[ui]).append('\n');
                                matched = true;
                            }
                        }
                        if (!matched) {
                            expected.append(tI[ti]).append("\tnull\n");
                        }
                    }
                    TestUtils.assertEquals(bindSql, sortedRows(expected), sortedRows(printFactoryRows(factory, sqlExecutionContext)));
                }
            } finally {
                bindVariableService.clear();
                sqlExecutionContext.setQueryEngine(previousEngine);
            }

            // one key's build rows span batches and page frames, and its matches span output batches
            execute("CREATE TABLE w AS (SELECT x::int y, 1 x, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            final StringBuilder tLeftW = new StringBuilder("i\ty\n");
            final StringBuilder wJoinT = new StringBuilder("y\ti\n");
            final StringBuilder tFullW = new StringBuilder("y\ti\n");
            for (int y = 1; y <= 5_000; y++) {
                tLeftW.append("1\t").append(y).append('\n');
                wJoinT.append(y).append("\t1\n").append(y).append("\t5\n");
                tFullW.append(y).append("\t1\n").append(y).append("\t5\n");
            }
            tLeftW.append("2\tnull\n3\tnull\n4\tnull\n");
            for (int y = 1; y <= 5_000; y++) {
                tLeftW.append("5\t").append(y).append('\n');
            }
            tFullW.append("null\t2\nnull\t3\nnull\t4\n");
            final String tLeftWPool = tLeftW.toString();
            sqlExecutionContext.changePageFrameSizes(100, 1_000);
            try {
                assertBatchJoinOrder("SELECT a.i, b.y FROM t a LEFT JOIN w b ON a.x = b.x LIMIT 3", "i\ty\n1\t5000\n1\t4999\n1\t4998\n", false, tLeftWPool);
                assertBatchJoinOrder("SELECT a.i, b.y FROM t a LEFT JOIN w b ON a.x = b.x LIMIT -3", "i\ty\n5\t3\n5\t2\n5\t1\n", false, tLeftWPool);
                assertBatchJoinOrder("SELECT a.i, b.y FROM t a LEFT JOIN w b ON a.x = b.x LIMIT 3", "i\ty\n1\t1\n1\t2\n1\t3\n", true, tLeftWPool);
                assertBatchJoinOrder("SELECT a.i, b.y FROM t a LEFT JOIN w b ON a.x = b.x LIMIT -3", "i\ty\n5\t4998\n5\t4999\n5\t5000\n", true, tLeftWPool);
                assertBatchJoinUnordered("SELECT a.i, b.y FROM t a LEFT JOIN w b ON a.x = b.x", tLeftWPool, null);
                assertBatchJoinUnordered("SELECT b.y, a.i FROM w b JOIN t a ON a.x = b.x", wJoinT.toString(), null);
                assertBatchJoinUnordered("SELECT b.y, a.i FROM t a FULL JOIN w b ON a.x = b.x", tFullW.toString(), null);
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
                final StringBuilder filt0 = new StringBuilder("id\tx\n");
                final StringBuilder filt1 = new StringBuilder("id\tx\n");
                for (int id = 1; id <= 2_000; id++) {
                    for (int vx = 1; vx <= 6; vx++) {
                        if ((id + vx) % 7 == 0) {
                            filt0.append(id).append('\t').append(vx).append('\n');
                        }
                    }
                    if (id % 3 == 0) {
                        filt1.append(id).append('\t').append(formatDouble(id)).append('\n');
                    }
                    filt1.append(id).append('\t').append(formatDouble(-id)).append('\n');
                }
                final String[] filteredExpected = {filt0.toString(), filt1.toString()};
                final String[][] filtered = {
                        {"SELECT t.id, v.x FROM t CROSS JOIN v WHERE serial_id(t.id + v.x) % 7 = 0", "Cross Join"},
                        {"SELECT t.id, e.x FROM t, UNNEST(t.a) e(x) WHERE serial_id(t.id) % 3 = 0 OR e.x < 0", "Unnest"}
                };
                for (int fi = 0; fi < filtered.length; fi++) {
                    final String[] sql = filtered[fi];
                    final String plan = explainBatch(compiler, context, sql[0]);
                    Assert.assertEquals(plan, 1, countPlanLines(plan, sql[1], 4));
                    Assert.assertEquals(plan, 1, countPlanLines(plan, "Filter", 1));
                    assertParallelBatchUnordered(compiler, context, sql[0], filteredExpected[fi]);
                }
                final String empty = "SELECT t.id, e.v, v.x FROM t JOIN e ON t.k = e.k CROSS JOIN (SELECT * FROM v WHERE see_v(x) > 0) v";
                final String plan = explainBatch(compiler, context, empty);
                Assert.assertEquals(plan, 1, countPlanLines(plan, "Cross Join", 4));
                Assert.assertEquals(plan, 1, countPlanLines(plan, "Hash Join", 4));
                vRows.set(0);
                TestUtils.assertEquals("id\tv\tx\n", printRows(compiler, context, empty, QueryEngine.BATCH));
                Assert.assertEquals(0, vRows.get());
                final StringBuilder fullExp = new StringBuilder("s\tv\n");
                for (int id = 1; id <= 2_000; id++) {
                    final int tk = id % 6;
                    for (int ux = 1; ux <= 30; ux++) {
                        if (ux % 9 == tk && (ux * 10) % 20 == 0) {
                            fullExp.append(id).append('-').append(ux * 10).append('\t').append(ux * 10).append('\n');
                        }
                    }
                }
                for (int ux = 1; ux <= 30; ux++) {
                    if (ux % 9 >= 6 && (ux * 10) % 20 == 0) {
                        fullExp.append('-').append(ux * 10).append('\t').append(ux * 10).append('\n');
                    }
                }
                final String full = "SELECT concat(t.id::VARCHAR, '-', u.v::VARCHAR) s, u.v FROM t FULL JOIN u ON t.k = u.k WHERE u.v IS NULL OR u.v % 20 = 0";
                final String fullPlan = explainBatch(compiler, context, full);
                Assert.assertEquals(fullPlan, 1, countPlanLines(fullPlan, "Hash Full Join", 4));
                Assert.assertEquals(fullPlan, 1, countPlanLines(fullPlan, "Filter", 4));
                // u's keys 6, 7 and 8 match no row of t and pass the filter only with v = 60, 70, 80 (or NULL)
                TestUtils.assertEquals(full, sortedRows(fullExp),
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
                final StringBuilder rightRows = new StringBuilder("id\tv\tc\n");
                final StringBuilder fullRows = new StringBuilder("id\tv\tc\n");
                for (int id = 1; id <= 2_000; id++) {
                    final int k = id % 10;
                    if (k >= 5) {
                        final int uv = k - 4;
                        final int wc = (uv % 3 + 1) * 100;
                        rightRows.append(id).append('\t').append(uv).append('\t').append(wc).append('\n');
                        fullRows.append(id).append('\t').append(uv).append('\t').append(wc).append('\n');
                    } else {
                        fullRows.append(id).append("\tnull\t999\n");
                    }
                }
                for (int uv = 6; uv <= 10; uv++) {
                    final int wc = (uv % 3 + 1) * 100;
                    rightRows.append("null\t").append(uv).append('\t').append(wc).append('\n');
                    fullRows.append("null\t").append(uv).append('\t').append(wc).append('\n');
                }
                final String rightExpectedSorted = sortedRows(rightRows);
                final String fullExpectedSorted = sortedRows(fullRows);
                for (Object[] chain : chains) {
                    final boolean isFull = chain[1].equals("Hash Full Join");
                    final String rows = "SELECT t.id, u.v, w.c " + chain[0];
                    final String plan = explainBatch(compiler, context, rows);
                    Assert.assertEquals(plan, 1, countPlanLines(plan, (String) chain[1], 4));
                    Assert.assertEquals(plan, 1, countPlanLines(plan, "Hash Join", 4) + countPlanLines(plan, "Hash Left Join", 4));
                    // the unmatched rows come in an order of the build's own, so the rows compare as a multiset
                    TestUtils.assertEquals(rows, isFull ? fullExpectedSorted : rightExpectedSorted,
                            sortedRows(printRows(compiler, context, rows, QueryEngine.BATCH)));
                    final String totals = "SELECT count(*) n, sum(u.v) v, count_distinct(t.id) ids, sum(CASE WHEN w.c = 999 THEN 1 ELSE 0 END) nulls " + chain[0];
                    final String totalsExpected = "n\tv\tids\tnulls\n" + chain[2] + "\t" + chain[3] + "\t" + (isFull ? 2000 : 1000) + "\t" + chain[4] + "\n";
                    assertParallelBatchOrdered(compiler, context, totals, totalsExpected);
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
                final int[][] uByK = new int[6][];
                uByK[1] = new int[]{50, 100};
                uByK[2] = new int[]{10, 60};
                uByK[3] = new int[]{20, 70};
                uByK[4] = new int[]{30, 80};
                uByK[5] = new int[]{40, 90};
                final StringBuilder c0 = new StringBuilder("id\tv\tc\n");
                final StringBuilder c1 = new StringBuilder("id\tv\tc\te\n");
                final StringBuilder c2 = new StringBuilder("id\tv\tc\n");
                final StringBuilder c3 = new StringBuilder("id\tc\n");
                final StringBuilder c4 = new StringBuilder("id\tc\te\n");
                final StringBuilder c5 = new StringBuilder("id\tc\ts\n");
                for (int wx = 1; wx <= 700; wx++) {
                    final int lo = (wx / 2) * 7 - 300;
                    final int tStart = Math.max(1, lo);
                    final int tEnd = Math.min(2_000, lo + 2);
                    boolean matchedTu = false;
                    boolean matchedT = false;
                    for (int tid = tStart; tid <= tEnd; tid++) {
                        matchedT = true;
                        final int k = tid % 6;
                        if (k != 0) {
                            matchedTu = true;
                            for (int uv : uByK[k]) {
                                c0.append(tid).append('\t').append(uv).append('\t').append(wx).append('\n');
                                c2.append(tid).append('\t').append(uv).append('\t').append(wx).append('\n');
                                if (wx <= 49) {
                                    c1.append(tid).append('\t').append(uv).append('\t').append(wx).append('\t').append(wx).append('\n');
                                    c1.append(tid).append('\t').append(uv).append('\t').append(wx).append('\t').append(wx + 50).append('\n');
                                }
                            }
                        } else {
                            c2.append(tid).append("\tnull\t").append(wx).append('\n');
                        }
                        c3.append(tid).append('\t').append(wx).append('\n');
                        if (wx <= 49) {
                            c4.append(tid).append('\t').append(wx).append('\t').append(wx).append('\n');
                            c4.append(tid).append('\t').append(wx).append('\t').append(wx + 50).append('\n');
                        } else {
                            c4.append(tid).append('\t').append(wx).append("\tnull\n");
                        }
                        c5.append(tid).append('\t').append(wx).append('\t').append(wx % 3).append('\n');
                    }
                    if (!matchedTu) {
                        c0.append("null\tnull\t").append(wx).append('\n');
                        if (wx <= 49) {
                            c1.append("null\tnull\t").append(wx).append('\t').append(wx).append('\n');
                            c1.append("null\tnull\t").append(wx).append('\t').append(wx + 50).append('\n');
                        }
                    }
                    if (!matchedT) {
                        c2.append("null\tnull\t").append(wx).append('\n');
                        c3.append("null\t").append(wx).append('\n');
                        if (wx <= 49) {
                            c4.append("null\t").append(wx).append('\t').append(wx).append('\n');
                            c4.append("null\t").append(wx).append('\t').append(wx + 50).append('\n');
                        } else {
                            c4.append("null\t").append(wx).append("\tnull\n");
                        }
                        c5.append("null\t").append(wx).append('\t').append(wx % 3).append('\n');
                    }
                }
                final String[] chainPools = {c0.toString(), c1.toString(), c2.toString(), c3.toString(), c4.toString(), c5.toString()};
                for (int ci = 0; ci < chains.length; ci++) {
                    final Object[] chain = chains[ci];
                    final String sql = (String) chain[0];
                    final String plan = explainBatch(compiler, context, sql);
                    Assert.assertEquals(plan, 1, countPlanLines(plan, "Nested Loop Left Join", 4));
                    Assert.assertEquals(plan, (int) chain[1], countPlanLines(plan, "Hash Join", 4) + countPlanLines(plan, "Hash Left Join", 4));
                    Assert.assertEquals(plan, (int) chain[2], countPlanLines(plan, "Ordered Gather", 1));
                    assertParallelBatchUnordered(compiler, context, sql, chainPools[ci]);
                    assertParallelBatchLimited(compiler, context, sql + " LIMIT 11", chainPools[ci], 11);
                    assertParallelBatchLimited(compiler, context, sql + " LIMIT -11", chainPools[ci], 11);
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
                assertParallelBatchUnordered(compiler, context, waiting, chainPools[0]);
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
            final TableData rData = TableData.read(engine, "r");
            final int rKCol = rData.col("k");
            final int rVCol = rData.col("v");
            final int rTsCol = rData.col("ts");
            final long[] rTs = new long[rData.rowCount];
            final Object[] rKeys = new Object[rData.rowCount];
            final long[] rV = new long[rData.rowCount];
            for (int ri = 0; ri < rData.rowCount; ri++) {
                rTs[ri] = rData.getLong(ri, rTsCol);
                rKeys[ri] = rData.getInt(ri, rKCol);
                rV[ri] = rData.getLong(ri, rVCol);
            }
            final long t0 = parseMicros("2024-01-01T00:00:00.000000Z");
            final long[] tTs = new long[3_000];
            final Object[] tKeys = new Object[3_000];
            for (int tid = 1; tid <= 3_000; tid++) {
                tTs[tid - 1] = t0 + (tid - 1L) * 20_000_000L;
                tKeys[tid - 1] = tid % 6;
            }
            final int[] asofK = asofJoinMatches(tTs, tKeys, rTs, rKeys, false, -1L);
            final int[] asofUnkeyed = asofJoinMatches(tTs, null, rTs, null, false, -1L);
            final int[] ltTol = asofJoinMatches(tTs, tKeys, rTs, rKeys, true, 40_000_000L);
            final StringBuilder e0 = new StringBuilder("id\tv\tc\n");
            final StringBuilder e1 = new StringBuilder("id\tv\tv1\n");
            final StringBuilder e2 = new StringBuilder("id\tv\tv1\n");
            final StringBuilder e3 = new StringBuilder("id\tv\tv1\n");
            final StringBuilder e4 = new StringBuilder("id\tx\tc\n");
            final StringBuilder e5 = new StringBuilder("id\tv\tx\n");
            final StringBuilder e6 = new StringBuilder("id\tv\tx\n");
            final List<String> e6Rows = new ArrayList<>(9_000);
            for (int tid = 1; tid <= 3_000; tid++) {
                final int ti = tid - 1;
                final int k = tid % 6;
                final int j = tid % 4;
                final String asofKStr = asofK[ti] >= 0 ? Long.toString(rV[asofK[ti]]) : "null";
                final String asofUnkeyedStr = asofUnkeyed[ti] >= 0 ? Long.toString(rV[asofUnkeyed[ti]]) : "null";
                final String ltTolStr = ltTol[ti] >= 0 ? Long.toString(rV[ltTol[ti]]) : "null";
                final String[] arr = {formatDouble(tid), formatDouble(-tid), formatDouble(tid % 3)};
                if (j != 0) {
                    final int wc = j * 100;
                    e0.append(tid).append('\t').append(asofKStr).append('\t').append(wc).append('\n');
                    for (String a : arr) {
                        e4.append(tid).append('\t').append(a).append('\t').append(wc).append('\n');
                    }
                }
                if (k < 5) {
                    final int v1 = k == 0 ? 50 : k * 10;
                    for (int uv : new int[]{v1, v1 + 50}) {
                        e1.append(tid).append('\t').append(uv).append('\t').append(asofKStr).append('\n');
                        e2.append(tid).append('\t').append(uv).append('\t').append(ltTolStr).append('\n');
                        e3.append(tid).append('\t').append(uv).append('\t').append(asofUnkeyedStr).append('\n');
                        for (String a : arr) {
                            e5.append(tid).append('\t').append(uv).append('\t').append(a).append('\n');
                        }
                    }
                }
                for (String a : arr) {
                    final String row = tid + "\t" + asofKStr + "\t" + a + "\n";
                    e6.append(row);
                    e6Rows.add(row);
                }
            }
            final StringBuilder e6First9 = new StringBuilder("id\tv\tx\n");
            final StringBuilder e6Last9 = new StringBuilder("id\tv\tx\n");
            for (int i = 0; i < 9; i++) {
                e6First9.append(e6Rows.get(i));
                e6Last9.append(e6Rows.get(e6Rows.size() - 9 + i));
            }
            final String[] pools = {e0.toString(), e1.toString(), e2.toString(), e3.toString(), e4.toString(), e5.toString(), e6.toString()};
            context.changePageFrameSizes(128, 128);
            try {
                for (int ci = 0; ci < chains.length; ci++) {
                    final Object[] chain = chains[ci];
                    final String sql = (String) chain[0];
                    final String plan = explainBatch(compiler, context, sql);
                    for (String operation : (String[]) chain[1]) {
                        Assert.assertEquals(plan, 1, countPlanLines(plan, operation, 4));
                    }
                    Assert.assertEquals(plan, 1, countPlanLines(plan, "Ordered Gather", 1));
                    if (ci == 6) {
                        assertParallelBatchOrdered(compiler, context, sql, pools[ci]);
                        assertParallelBatchOrdered(compiler, context, sql + " LIMIT 9", e6First9);
                        assertParallelBatchOrdered(compiler, context, sql + " LIMIT -9", e6Last9);
                    } else {
                        assertParallelBatchUnordered(compiler, context, sql, pools[ci]);
                        assertParallelBatchLimited(compiler, context, sql + " LIMIT 9", pools[ci], 9);
                        assertParallelBatchLimited(compiler, context, sql + " LIMIT -9", pools[ci], 9);
                    }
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
            final TableData sData = TableData.read(engine, "s");
            final int sJ = sData.col("j");
            final int sV = sData.col("v");
            final int sTsCol = sData.col("ts");
            final long[] sAllTs = new long[sData.rowCount];
            final Object[] sAllKeys = new Object[sData.rowCount];
            final long[] sAllV = new long[sData.rowCount];
            final LongList sEvenTsList = new LongList();
            final LongList sEvenVList = new LongList();
            for (int r = 0; r < sData.rowCount; r++) {
                final long ts = sData.getLong(r, sTsCol);
                final int j = sData.getInt(r, sJ);
                final long v = sData.getLong(r, sV);
                sAllTs[r] = ts;
                sAllKeys[r] = j;
                sAllV[r] = v;
                if (v % 2 == 0) {
                    sEvenTsList.add(ts);
                    sEvenVList.add(v);
                }
            }
            final long t0 = parseMicros("2024-01-01T00:00:00.000000Z");
            final long[] tAllTs = new long[3_000];
            final Object[] tAllKeys = new Object[3_000];
            final IntList tFiltIds = new IntList();
            final LongList tFiltTsList = new LongList();
            for (int tid = 1; tid <= 3_000; tid++) {
                final long ts = t0 + (tid - 1L) * 30_000_000L;
                tAllTs[tid - 1] = ts;
                tAllKeys[tid - 1] = tid % 4;
                if (tid % 3 != 0) {
                    tFiltIds.add(tid);
                    tFiltTsList.add(ts);
                }
            }
            final long[] tFiltTs = new long[tFiltTsList.size()];
            for (int i = 0; i < tFiltTs.length; i++) {
                tFiltTs[i] = tFiltTsList.getQuick(i);
            }
            final long[] sEvenTs = new long[sEvenTsList.size()];
            for (int i = 0; i < sEvenTs.length; i++) {
                sEvenTs[i] = sEvenTsList.getQuick(i);
            }
            final StringBuilder exp0 = new StringBuilder("id\tv\tc\tv1\n");
            for (int[] pair : spliceJoinPairs(tFiltTs, null, sEvenTs, null)) {
                if (pair[0] < 0) {
                    continue;
                }
                final int tid = tFiltIds.getQuick(pair[0]);
                final int k = tid % 6;
                final int j = tid % 4;
                if (k < 5 && j != 0) {
                    final int v1 = k == 0 ? 50 : k * 10;
                    final String svStr = pair[1] >= 0 ? Long.toString(sEvenVList.getQuick(pair[1])) : "null";
                    exp0.append(tid).append('\t').append(svStr).append('\t').append(j * 100).append('\t').append(v1).append('\n');
                    exp0.append(tid).append('\t').append(svStr).append('\t').append(j * 100).append('\t').append(v1 + 50).append('\n');
                }
            }
            final int[] asofMatch = asofJoinMatches(tAllTs, tAllKeys, sAllTs, sAllKeys, false, -1);
            final int[] ltMatch = asofJoinMatches(tAllTs, tAllKeys, sAllTs, sAllKeys, true, 60_000_000L);
            final StringBuilder exp1 = new StringBuilder("id\tv\tv1\tc\n");
            final StringBuilder exp2 = new StringBuilder("id\tv\tv1\tc\n");
            for (int tid = 1; tid <= 3_000; tid++) {
                final int k = tid % 6;
                if (k >= 5) {
                    continue;
                }
                final int j = tid % 4;
                final int v1 = k == 0 ? 50 : k * 10;
                final int aIdx = asofMatch[tid - 1];
                final String aSv = aIdx >= 0 ? Long.toString(sAllV[aIdx]) : "null";
                final int lIdx = ltMatch[tid - 1];
                final String lSv = lIdx >= 0 ? Long.toString(sAllV[lIdx]) : "null";
                final String lWc = lIdx >= 0 && j != 0 ? Integer.toString(j * 100) : "null";
                for (int uv : new int[]{v1, v1 + 50}) {
                    if (j != 0) {
                        exp1.append(tid).append('\t').append(uv).append('\t').append(aSv).append('\t').append(j * 100).append('\n');
                    }
                    exp2.append(tid).append('\t').append(uv).append('\t').append(lSv).append('\t').append(lWc).append('\n');
                }
            }
            final String[] pools = {exp0.toString(), exp1.toString(), exp2.toString()};
            context.changePageFrameSizes(128, 128);
            try {
                for (int ci = 0; ci < chains.length; ci++) {
                    final String[] chain = chains[ci];
                    final String sql = chain[0];
                    final String plan = explainBatch(compiler, context, sql);
                    Assert.assertEquals(plan, 1, countPlanLines(plan, chain[1], Integer.parseInt(chain[2])));
                    Assert.assertEquals(plan, chain[3].equals("Hash Join") ? 2 : 1, countPlanLines(plan, "Hash Join", 4));
                    Assert.assertEquals(plan, 1, countPlanLines(plan, chain[3], 4) - (chain[3].equals("Hash Join") ? 1 : 0));
                    assertParallelBatchUnordered(compiler, context, sql, pools[ci]);
                    assertParallelBatchLimited(compiler, context, sql + " LIMIT 11", pools[ci], 11);
                    assertParallelBatchLimited(compiler, context, sql + " LIMIT -11", pools[ci], 11);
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
            final TableData t = TableData.read(engine, "t");
            final TableData u = TableData.read(engine, "u");
            final int tId = t.col("id"), tK = t.col("k"), tS = t.col("s"), tV = t.col("v");
            final int uK = u.col("k"), uS = u.col("s"), uD = u.col("d");
            final StringBuilder p0 = new StringBuilder("id\tk\td\tv\n");
            final StringBuilder p1 = new StringBuilder("id\tk\td\tv\n");
            final StringBuilder p2 = new StringBuilder("id\tk\td\n");
            final StringBuilder u0 = new StringBuilder("id\tk\td\tv\n");
            final StringBuilder u1 = new StringBuilder("id\tk\td\tv\n");
            final boolean[] uMatchedRight = new boolean[u.rowCount];
            final boolean[] uMatchedFull = new boolean[u.rowCount];
            for (int ti = 0; ti < t.rowCount; ti++) {
                boolean mS = false, mKd = false, mFull = false;
                for (int ui = 0; ui < u.rowCount; ui++) {
                    if (t.getInt(ti, tK) == u.getInt(ui, uK)) {
                        p0.append(t.printed[ti][tId]).append('\t').append(u.printed[ui][uK]).append('\t')
                                .append(u.printed[ui][uD]).append('\t').append(t.printed[ti][tV]).append('\n');
                        if (!u.isNull[ui][uD] && u.getDouble(ui, uD) > 1.0) {
                            p2.append(t.printed[ti][tId]).append('\t').append(u.printed[ui][uK]).append('\t').append(u.printed[ui][uD]).append('\n');
                            mKd = true;
                        }
                    }
                    if (Objects.equals(t.joinKey(ti, tS), u.joinKey(ui, uS))) {
                        final String row = t.printed[ti][tId] + "\t" + u.printed[ui][uK] + "\t" + u.printed[ui][uD] + "\t" + t.printed[ti][tV] + "\n";
                        p1.append(row);
                        u0.append(row);
                        mS = true;
                        uMatchedRight[ui] = true;
                        if (!t.isNull[ti][tV]) {
                            u1.append(row);
                            mFull = true;
                            uMatchedFull[ui] = true;
                        }
                    }
                }
                if (!mS) {
                    p1.append(t.printed[ti][tId]).append("\tnull\tnull\t").append(t.printed[ti][tV]).append('\n');
                }
                if (!mKd) {
                    p2.append(t.printed[ti][tId]).append("\tnull\tnull\n");
                }
                if (!mFull) {
                    u1.append(t.printed[ti][tId]).append("\tnull\tnull\t").append(t.printed[ti][tV]).append('\n');
                }
            }
            for (int ui = 0; ui < u.rowCount; ui++) {
                if (!uMatchedRight[ui]) {
                    u0.append("null\t").append(u.printed[ui][uK]).append('\t').append(u.printed[ui][uD]).append("\t\n");
                }
                if (!uMatchedFull[ui]) {
                    u1.append("null\t").append(u.printed[ui][uK]).append('\t').append(u.printed[ui][uD]).append("\t\n");
                }
            }
            final String[][] perProbeRow = {
                    {"SELECT t.id, u.k, u.d, t.v FROM t JOIN u ON t.k = u.k", p0.toString()},
                    {"SELECT t.id, u.k, u.d, t.v FROM t LEFT JOIN u ON t.s = u.s", p1.toString()},
                    {"SELECT t.id, u.k, u.d FROM t LEFT JOIN u ON t.k = u.k AND u.d > 1", p2.toString()}
            };
            final String[][] unordered = {
                    {"SELECT t.id, u.k, u.d, t.v FROM t RIGHT JOIN u ON t.s = u.s", u0.toString()},
                    {"SELECT t.id, u.k, u.d, t.v FROM t FULL JOIN u ON t.s = u.s AND t.v IS NOT NULL", u1.toString()}
            };
            for (String[] q : perProbeRow) {
                assertBatchJoinUnordered(q[0], q[1], null);
            }
            for (String[] q : unordered) {
                assertBatchUnordered(q[0], q[1]);
            }
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-02'");
            execute("ALTER TABLE u CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-02', '2024-01-03'");
            assertBatch("SELECT count() FROM table_partitions('t') WHERE isParquet", "count\n2\n", null);
            assertBatch("SELECT count() FROM table_partitions('u') WHERE isParquet", "count\n3\n", null);
            for (String[] q : perProbeRow) {
                assertBatchJoinUnordered(q[0], q[1], null);
            }
            for (String[] q : unordered) {
                assertBatchUnordered(q[0], q[1]);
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
            final long t0 = parseMicros("2024-01-01T00:00:00.000000Z");
            final StringBuilder cross = new StringBuilder("id\tv\n");
            final StringBuilder crossTs = new StringBuilder("id\tv\tts\n");
            final StringBuilder crossFilt = new StringBuilder("id\tv\n");
            final StringBuilder innerDiv20 = new StringBuilder("id\tv\n");
            final StringBuilder leftEq = new StringBuilder("id\tv\n");
            final StringBuilder leftDiv10 = new StringBuilder("id\tv\n");
            final StringBuilder fullEq = new StringBuilder("id\tv\n");
            final StringBuilder fullDiv10 = new StringBuilder("id\tv\n");
            final StringBuilder leftEmpty = new StringBuilder("id\tv\n");
            final boolean[] uMatchedEq = new boolean[70];
            final boolean[] uMatchedDiv10 = new boolean[70];
            for (int id = 1; id <= 40; id++) {
                final int a = id % 3;
                final String tsStr = formatTimestamp(t0 + (id - 1L) * 3_600_000_000L);
                boolean mEq = false, mDiv10 = false;
                for (int ux = 1; ux <= 70; ux++) {
                    final int v = ux * 10;
                    final int b = ux % 5;
                    cross.append(id).append('\t').append(v).append('\n');
                    crossTs.append(id).append('\t').append(v).append('\t').append(tsStr).append('\n');
                    if (a + b > 4) {
                        crossFilt.append(id).append('\t').append(v).append('\n');
                    }
                    if (id > v / 20) {
                        innerDiv20.append(id).append('\t').append(v).append('\n');
                    }
                    if (id * 10 == v + 300) {
                        leftEq.append(id).append('\t').append(v).append('\n');
                        fullEq.append(id).append('\t').append(v).append('\n');
                        mEq = true;
                        uMatchedEq[ux - 1] = true;
                    }
                    if (id > v / 10) {
                        leftDiv10.append(id).append('\t').append(v).append('\n');
                        fullDiv10.append(id).append('\t').append(v).append('\n');
                        mDiv10 = true;
                        uMatchedDiv10[ux - 1] = true;
                    }
                }
                if (!mEq) {
                    leftEq.append(id).append("\tnull\n");
                    fullEq.append(id).append("\tnull\n");
                }
                if (!mDiv10) {
                    leftDiv10.append(id).append("\tnull\n");
                    fullDiv10.append(id).append("\tnull\n");
                }
                leftEmpty.append(id).append("\tnull\n");
            }
            for (int ux = 1; ux <= 70; ux++) {
                final int v = ux * 10;
                if (!uMatchedEq[ux - 1]) {
                    fullEq.append("null\t").append(v).append('\n');
                }
                if (!uMatchedDiv10[ux - 1]) {
                    fullDiv10.append("null\t").append(v).append('\n');
                }
            }
            final StringBuilder rightDiv10 = new StringBuilder("id\tv\n");
            final StringBuilder rightEq = new StringBuilder("id\tv\n");
            for (int ux = 1; ux <= 70; ux++) {
                final int v = ux * 10;
                boolean mDiv10 = false, mEq = false;
                for (int id = 1; id <= 40; id++) {
                    if (id > v / 10) {
                        rightDiv10.append(id).append('\t').append(v).append('\n');
                        mDiv10 = true;
                    }
                    if (id * 10 == v + 300) {
                        rightEq.append(id).append('\t').append(v).append('\n');
                        mEq = true;
                    }
                }
                if (!mDiv10) {
                    rightDiv10.append("null\t").append(v).append('\n');
                }
                if (!mEq) {
                    rightEq.append("null\t").append(v).append('\n');
                }
            }
            // master order, and the slave rows of each master row in slave order
            assertBatch("SELECT t.id, u.v FROM t CROSS JOIN u", cross.toString(), null);
            assertBatch("SELECT t.id, u.v, t.ts FROM t CROSS JOIN u", crossTs.toString(), "ts");
            assertBatch("SELECT t.id, u.v FROM t CROSS JOIN u WHERE t.a + u.b > 4", crossFilt.toString(), null);
            assertBatch("SELECT t.id, u.v FROM t JOIN u ON t.id > u.v / 20", innerDiv20.toString(), null);
            assertBatch("SELECT t.id, u.v FROM t LEFT JOIN u ON t.id * 10 = u.v + 300", leftEq.toString(), null);
            assertBatch("SELECT t.id, u.v FROM t LEFT JOIN u ON t.id > u.v / 10", leftDiv10.toString(), null);
            // the slave rows in slave order, and the master rows of each slave row in master order
            assertBatch("SELECT t.id, u.v FROM t RIGHT JOIN u ON t.id > u.v / 10", rightDiv10.toString(), null);
            assertBatch("SELECT t.id, u.v FROM t RIGHT JOIN u ON t.id * 10 = u.v + 300", rightEq.toString(), null);
            // unmatched slave rows follow in slave order
            assertBatch("SELECT t.id, u.v FROM t FULL JOIN u ON t.id * 10 = u.v + 300", fullEq.toString(), null);
            assertBatch("SELECT t.id, u.v FROM t FULL JOIN u ON t.id > u.v / 10", fullDiv10.toString(), null);
            assertBatch("SELECT t.id, e.v FROM t CROSS JOIN e", "id\tv\n", null);
            assertBatch("SELECT t.id, e.v FROM t LEFT JOIN e ON t.id < e.v", leftEmpty.toString(), null);
            assertBatch("SELECT t.id, e.v FROM t RIGHT JOIN e ON t.id < e.v", "id\tv\n", null);
            assertBatch("SELECT t.id, e.v FROM t FULL JOIN e ON t.id < e.v", leftEmpty.toString(), null);
            assertBatch("SELECT t.id, e.v FROM e FULL JOIN t ON t.id < e.v", leftEmpty.toString(), null);
            assertBatch("SELECT e.v, t.id FROM e CROSS JOIN t", "v\tid\n", null);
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
            final TableData wData = TableData.read(engine, "w");
            final int wS = wData.col("s");
            final StringBuilder p0 = new StringBuilder("id\tv\n");
            final StringBuilder p1 = new StringBuilder("id\tv\n");
            final StringBuilder p2 = new StringBuilder("id\tv\n");
            final StringBuilder innerTu = new StringBuilder("id\tv\n");
            for (int tid = 1; tid <= 4; tid++) {
                final int k = tid % 3;
                if (k == 2) {
                    p0.append(tid).append("\tnull\n");
                    p1.append(tid).append("\tnull\n");
                    p2.append(tid).append("\tnull\n");
                } else {
                    for (int v = k == 0 ? 2 : 1; v <= 5_000; v += 2) {
                        p0.append(tid).append('\t').append(v).append('\n');
                        innerTu.append(tid).append('\t').append(v).append('\n');
                        if (v % 7 != 0) {
                            p1.append(tid).append('\t').append(v).append('\n');
                        }
                        if (v > 4_998) {
                            p2.append(tid).append('\t').append(v).append('\n');
                        }
                    }
                }
            }
            final StringBuilder p3 = new StringBuilder("id\tv\ts\n");
            for (int id = 1; id <= 5_000; id++) {
                p3.append(id).append('\t').append(id).append('\t').append(wData.printed[id - 1][wS]).append('\n');
            }
            final StringBuilder p4 = new StringBuilder("id\tv\n");
            final StringBuilder fullUw = new StringBuilder("v\tid\n");
            for (int id = 1; id <= 100_000; id++) {
                if (id % 3 == 0 && id / 3 <= 5_000) {
                    p4.append(id).append('\t').append(id / 3).append('\n');
                } else {
                    p4.append(id).append("\tnull\n");
                }
                if (id % 50 == 0) {
                    fullUw.append(id / 50).append('\t').append(id).append('\n');
                } else {
                    fullUw.append("null\t").append(id).append('\n');
                }
            }
            for (int v = 2_001; v <= 5_000; v++) {
                fullUw.append(v).append("\tnull\n");
            }
            final StringBuilder rightTu = new StringBuilder("id\tv\n");
            for (int v = 1; v <= 5_000; v++) {
                if (v % 2 == 1) {
                    if (v % 4 != 1) {
                        rightTu.append("1\t").append(v).append('\n');
                    }
                    rightTu.append("4\t").append(v).append('\n');
                } else {
                    rightTu.append("3\t").append(v).append('\n');
                }
            }
            final String[][] perProbeRow = {
                    // each probe row matches 2,500 rows, so its matches span output batches
                    {"SELECT t.id, u.v FROM t LEFT JOIN u ON t.k = u.k", p0.toString()},
                    {"SELECT t.id, u.v FROM t LEFT JOIN u ON t.k = u.k AND u.v % 7 <> 0", p1.toString()},
                    {"SELECT t.id, u.v FROM t LEFT JOIN u ON t.k = u.k AND u.v > 4_998", p2.toString()},
                    // the map grows to 100,000 keys
                    {"SELECT w.id, u.v, w.s FROM w JOIN u ON w.k = u.v", p3.toString()},
                    {"SELECT w.id, u.v FROM w LEFT JOIN u ON w.k = u.v3", p4.toString()}
            };
            final String fullUwStr = fullUw.toString();
            for (String[] q : perProbeRow) {
                assertBatchJoinUnordered(q[0], q[1], null);
            }
            // the plan hashes the smaller master, whose rows each slave row matches
            assertBatchJoinUnordered("SELECT t.id, u.v FROM t JOIN u ON t.k = u.k", innerTu.toString(), null);
            assertBatchUnordered("SELECT t.id, u.v FROM t RIGHT JOIN u ON t.k = u.k AND t.id <> u.v % 4", rightTu.toString());
            assertBatchUnordered("SELECT u.v, w.id FROM u FULL JOIN w ON u.v50 = w.k", fullUwStr);
            sqlExecutionContext.changePageFrameSizes(100, 1_000);
            try {
                for (String[] q : perProbeRow) {
                    assertBatchJoinUnordered(q[0], q[1], null);
                }
                assertBatchUnordered("SELECT u.v, w.id FROM u FULL JOIN w ON u.v50 = w.k", fullUwStr);
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
            // t holds k = 1, 2, 0, 1 and u holds k = x % 2: twice the 2,500 odd x, once the 2,500 even x
            assertBatch("SELECT count() c, sum(u.v) s FROM t JOIN u ON t.k = u.k", "c\ts\n7500\t18752500\n", null);
            // the matches of the first probe row fill an output batch, and the next probe row is NULL-extended
            execute("CREATE TABLE f AS (SELECT x::int id, CASE WHEN x = 1 THEN 0 ELSE 7 END k, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(3)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE g AS (SELECT x::int v, 0 k FROM long_sequence(2_048))");
            final StringBuilder fgExp = new StringBuilder("id\tv\n");
            for (int v = 1; v <= 2_048; v++) {
                fgExp.append("1\t").append(v).append('\n');
            }
            fgExp.append("2\tnull\n3\tnull\n");
            assertBatchJoinUnordered("SELECT f.id, g.v FROM f LEFT JOIN g ON f.k = g.k", fgExp.toString(), null);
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
                    final String[] pgLines = printRows(compiler, context, "SELECT oid, relnamespace FROM pg_catalog.pg_class()", QueryEngine.BATCH).split("\n");
                    final int pgCount = pgLines.length - 1;
                    final int[] pgOid = new int[pgCount];
                    final int[] pgNs = new int[pgCount];
                    for (int i = 0; i < pgCount; i++) {
                        final String[] parts = pgLines[i + 1].split("\t");
                        pgOid[i] = Integer.parseInt(parts[0]);
                        pgNs[i] = Integer.parseInt(parts[1]);
                    }
                    final Map<Long, LongList> bByK = new HashMap<>();
                    for (long y = 1; y <= rows[1]; y++) {
                        bByK.computeIfAbsent((y * 31L) % 997L, _ -> new LongList()).add(y);
                    }
                    for (int ji = 0; ji < joins.length; ji++) {
                        final List<long[]> out = new ArrayList<>();
                        for (long x = 1; x <= rows[0]; x++) {
                            final long ak = (x * 7_919L) % 1_000L;
                            for (int pi = 0; pi < pgCount; pi++) {
                                final int oid = pgOid[pi];
                                final int ns = pgNs[pi];
                                if (ji == 0 || ji == 1) {
                                    final LongList ys = bByK.get(ak);
                                    if (ys != null) {
                                        for (int k = 0, kn = ys.size(); k < kn; k++) {
                                            out.add(new long[]{x, ys.getQuick(k), oid, ns});
                                        }
                                    }
                                } else if (ji == 2) {
                                    for (long y = 1; y <= Math.min(3, rows[1]); y++) {
                                        out.add(new long[]{x, y, oid, ns});
                                    }
                                } else if (ji == 3) {
                                    final LongList ys = bByK.get((long) oid);
                                    if (ys != null) {
                                        for (int k = 0, kn = ys.size(); k < kn; k++) {
                                            out.add(new long[]{x, ys.getQuick(k), oid, ns});
                                        }
                                    }
                                } else {
                                    final LongList ys = bByK.get(ak);
                                    boolean matched = false;
                                    if (ys != null) {
                                        for (int k = 0, kn = ys.size(); k < kn; k++) {
                                            final long y = ys.getQuick(k);
                                            if (oid % 7 < y % 5) {
                                                out.add(new long[]{x, y, oid, ns});
                                                matched = true;
                                            }
                                        }
                                    }
                                    if (ji == 6 && !matched) {
                                        out.add(new long[]{x, Numbers.LONG_NULL, oid, ns});
                                    }
                                }
                            }
                        }
                        out.sort((r1, r2) -> {
                            int cmp = Long.compare(r1[0], r2[0]);
                            if (cmp != 0) return cmp;
                            cmp = Long.compare(r1[1], r2[1]);
                            if (cmp != 0) return cmp;
                            cmp = Long.compare(r1[2], r2[2]);
                            return cmp != 0 ? cmp : Long.compare(r1[3], r2[3]);
                        });
                        final StringBuilder expected = new StringBuilder("x\ty\tn\tm\n");
                        for (long[] r : out) {
                            expected.append(r[0]).append('\t')
                                    .append(r[1] == Numbers.LONG_NULL ? "null" : Long.toString(r[1])).append('\t')
                                    .append(r[2]).append('\t').append(r[3]).append('\n');
                        }
                        final String sql = "SELECT x, y, (r).oid n, (r).relnamespace m FROM " + joins[ji] + " ORDER BY x, y, n, m";
                        TestUtils.assertEquals(sql, expected, printRows(compiler, context, sql, QueryEngine.BATCH));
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
            final TableData a = TableData.read(engine, "all_types");
            final TableData b = TableData.read(engine, "b");
            final int aTs = a.col("ts"), bTs = b.col("ts");
            for (String column : SORT_KEY_COLUMNS) {
                final int ca = a.col(column), cb = b.col(column);
                final Map<Object, IntList> bIdx = new HashMap<>();
                for (int r = 0; r < b.rowCount; r++) {
                    bIdx.computeIfAbsent(b.joinKey(r, cb), _ -> new IntList()).add(r);
                }
                final String bNull = TableData.nullPrinted(b.colTypes[cb]);
                final StringBuilder inner = new StringBuilder("ts\tts1\n");
                final StringBuilder left = new StringBuilder("ts\tts1\t").append(column).append('\n');
                for (int ra = 0; ra < a.rowCount; ra++) {
                    final IntList list = bIdx.get(a.joinKey(ra, ca));
                    if (list != null) {
                        for (int i = 0, n = list.size(); i < n; i++) {
                            final int rb = list.getQuick(i);
                            inner.append(a.printed[ra][aTs]).append('\t').append(b.printed[rb][bTs]).append('\n');
                            left.append(a.printed[ra][aTs]).append('\t').append(b.printed[rb][bTs]).append('\t').append(b.printed[rb][cb]).append('\n');
                        }
                    } else {
                        left.append(a.printed[ra][aTs]).append("\t\t").append(bNull).append('\n');
                    }
                }
                assertBatchJoinUnordered("SELECT a.ts, b.ts FROM all_types a JOIN b ON a." + column + " = b." + column, inner.toString(), null);
                assertBatchJoinUnordered("SELECT a.ts, b.ts, b." + column + " FROM all_types a LEFT JOIN b ON a." + column + " = b." + column, left.toString(), "ts");
            }
            final String[][] mixed = {
                    {"a_symbol", "s_str"}, {"a_symbol", "s_vc"}, {"a_string", "str_vc"}, {"a_varchar", "str_vc"},
                    {"a_string", "s_str"}, {"ts", "ts_ns"}
            };
            for (String[] pair : mixed) {
                final int ca = a.col(pair[0]), cb = b.col(pair[1]);
                final boolean isTsMix = "ts".equals(pair[0]);
                final Map<Object, IntList> bIdx = new HashMap<>();
                for (int r = 0; r < b.rowCount; r++) {
                    final Object k = isTsMix ? (b.isNull[r][cb] ? NULL_KEY : b.getLong(r, cb)) : b.joinKey(r, cb);
                    bIdx.computeIfAbsent(k, _ -> new IntList()).add(r);
                }
                final StringBuilder ab = new StringBuilder("ts\tts1\n");
                final StringBuilder ba = new StringBuilder("ts\tts1\n");
                for (int ra = 0; ra < a.rowCount; ra++) {
                    final Object k = isTsMix ? (a.isNull[ra][ca] ? NULL_KEY : a.getLong(ra, ca) * 1_000L) : a.joinKey(ra, ca);
                    final IntList list = bIdx.get(k);
                    if (list != null) {
                        for (int i = 0, n = list.size(); i < n; i++) {
                            final int rb = list.getQuick(i);
                            ab.append(a.printed[ra][aTs]).append('\t').append(b.printed[rb][bTs]).append('\n');
                            ba.append(b.printed[rb][bTs]).append('\t').append(a.printed[ra][aTs]).append('\n');
                        }
                    }
                }
                assertBatchJoinUnordered("SELECT a.ts, b.ts FROM all_types a JOIN b ON a." + pair[0] + " = b." + pair[1], ab.toString(), null);
                // the plan hashes the smaller master
                assertBatchJoinUnordered("SELECT b.ts, a.ts FROM b JOIN all_types a ON a." + pair[0] + " = b." + pair[1], ba.toString(), null);
            }
            final int aInt = a.col("a_int"), aSym = a.col("a_symbol"), aL256 = a.col("a_long256");
            final int bInt = b.col("a_int"), bSvc = b.col("s_vc"), bL256 = b.col("a_long256");
            final StringBuilder comp1 = new StringBuilder("ts\tts1\n");
            for (int ra = 0; ra < a.rowCount; ra++) {
                for (int rb = 0; rb < b.rowCount; rb++) {
                    if (Objects.equals(a.joinKey(ra, aInt), b.joinKey(rb, bInt))
                            && Objects.equals(a.joinKey(ra, aSym), b.joinKey(rb, bSvc))
                            && Objects.equals(a.joinKey(ra, aL256), b.joinKey(rb, bL256))) {
                        comp1.append(a.printed[ra][aTs]).append('\t').append(b.printed[rb][bTs]).append('\n');
                    }
                }
            }
            assertBatchJoinUnordered("SELECT a.ts, b.ts FROM all_types a JOIN b ON a.a_int = b.a_int AND a.a_symbol = b.s_vc AND a.a_long256 = b.a_long256",
                    comp1.toString(), null);
            final int aDec = a.col("a_decimal256"), aUuid = a.col("a_uuid");
            final int bDec = b.col("a_decimal256"), bUuid = b.col("a_uuid");
            final StringBuilder comp2 = new StringBuilder("ts\tts1\n");
            for (int ra = 0; ra < a.rowCount; ra++) {
                for (int rb = 0; rb < b.rowCount; rb++) {
                    if (Objects.equals(a.joinKey(ra, aDec), b.joinKey(rb, bDec))
                            && Objects.equals(a.joinKey(ra, aUuid), b.joinKey(rb, bUuid))) {
                        comp2.append(a.printed[ra][aTs]).append('\t').append(b.printed[rb][bTs]).append('\n');
                    }
                }
            }
            assertBatchJoinUnordered("SELECT a.ts, b.ts FROM all_types a JOIN b ON a.a_decimal256 = b.a_decimal256 AND a.a_uuid = b.a_uuid",
                    comp2.toString(), null);
            final int aIp = a.col("a_ipv4"), aCh = a.col("a_char");
            final int bIp = b.col("a_ipv4"), bCh = b.col("a_char");
            final boolean[] bMatchedFull = new boolean[b.rowCount];
            final StringBuilder comp3 = new StringBuilder("ts\tts1\ta_ipv4\n");
            for (int ra = 0; ra < a.rowCount; ra++) {
                boolean matched = false;
                for (int rb = 0; rb < b.rowCount; rb++) {
                    if (Objects.equals(a.joinKey(ra, aIp), b.joinKey(rb, bIp))
                            && Objects.equals(a.joinKey(ra, aCh), b.joinKey(rb, bCh))) {
                        comp3.append(a.printed[ra][aTs]).append('\t').append(b.printed[rb][bTs]).append('\t').append(b.printed[rb][bIp]).append('\n');
                        matched = true;
                        bMatchedFull[rb] = true;
                    }
                }
                if (!matched) {
                    comp3.append(a.printed[ra][aTs]).append("\t\t\n");
                }
            }
            for (int rb = 0; rb < b.rowCount; rb++) {
                if (!bMatchedFull[rb]) {
                    comp3.append('\t').append(b.printed[rb][bTs]).append('\t').append(b.printed[rb][bIp]).append('\n');
                }
            }
            assertBatchUnordered("SELECT a.ts, b.ts, b.a_ipv4 FROM all_types a FULL JOIN b ON a.a_ipv4 = b.a_ipv4 AND a.a_char = b.a_char",
                    comp3.toString());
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
            final TableData t = TableData.read(engine, "t");
            final TableData u = TableData.read(engine, "u");
            final int tId = t.col("id"), tK = t.col("k"), tS = t.col("s"), tTs = t.col("ts");
            final int uV = u.col("v"), uK = u.col("k"), uS = u.col("s");
            final StringBuilder q1 = new StringBuilder("id\tv\ts\ts1\n");
            final StringBuilder q2 = new StringBuilder("id\tv\tts\n");
            final StringBuilder q3 = new StringBuilder("id\tv\ts\ts1\n");
            final StringBuilder q4 = new StringBuilder("id\tv\tts\n");
            final StringBuilder q5 = new StringBuilder("id\tv\n");
            final StringBuilder q6 = new StringBuilder("v\tid\n");
            final StringBuilder q7 = new StringBuilder("id\tv\ts\ts1\n");
            final StringBuilder q8 = new StringBuilder("id\tv\ts\ts1\n");
            final StringBuilder q9 = new StringBuilder("id\tv\n");
            final StringBuilder q10 = new StringBuilder("v\tid\n");
            final StringBuilder q11 = new StringBuilder("id\tv\n");
            final boolean[] uMatchedK = new boolean[u.rowCount];
            final boolean[] uMatchedKS = new boolean[u.rowCount];
            for (int ti = 0; ti < t.rowCount; ti++) {
                boolean mK = false, mKS = false;
                for (int ui = 0; ui < u.rowCount; ui++) {
                    if (t.getInt(ti, tK) == u.getInt(ui, uK)) {
                        final String rowS = t.printed[ti][tId] + "\t" + u.printed[ui][uV] + "\t" + t.printed[ti][tS] + "\t" + u.printed[ui][uS] + "\n";
                        final String rowTs = t.printed[ti][tId] + "\t" + u.printed[ui][uV] + "\t" + t.printed[ti][tTs] + "\n";
                        q1.append(rowS);
                        q2.append(rowTs);
                        q3.append(rowS);
                        q4.append(rowTs);
                        q6.append(u.printed[ui][uV]).append('\t').append(t.printed[ti][tId]).append('\n');
                        q7.append(rowS);
                        q8.append(rowS);
                        q10.append(u.printed[ui][uV]).append('\t').append(t.printed[ti][tId]).append('\n');
                        mK = true;
                        uMatchedK[ui] = true;
                        if (!u.isNull[ui][uK] && u.getInt(ui, uK) < 9) {
                            q11.append(t.printed[ti][tId]).append('\t').append(u.printed[ui][uV]).append('\n');
                        }
                        if (Objects.equals(t.joinKey(ti, tS), u.joinKey(ui, uS))) {
                            q5.append(t.printed[ti][tId]).append('\t').append(u.printed[ui][uV]).append('\n');
                            q9.append(t.printed[ti][tId]).append('\t').append(u.printed[ui][uV]).append('\n');
                            mKS = true;
                            uMatchedKS[ui] = true;
                        }
                    }
                }
                if (!mK) {
                    q3.append(t.printed[ti][tId]).append("\tnull\t").append(t.printed[ti][tS]).append("\t\n");
                    q4.append(t.printed[ti][tId]).append("\tnull\t").append(t.printed[ti][tTs]).append('\n');
                    q8.append(t.printed[ti][tId]).append("\tnull\t").append(t.printed[ti][tS]).append("\t\n");
                    q10.append("null\t").append(t.printed[ti][tId]).append('\n');
                }
                if (!mKS) {
                    q5.append(t.printed[ti][tId]).append("\tnull\n");
                    q9.append(t.printed[ti][tId]).append("\tnull\n");
                }
            }
            for (int ui = 0; ui < u.rowCount; ui++) {
                if (!uMatchedK[ui]) {
                    q6.append(u.printed[ui][uV]).append("\tnull\n");
                    q7.append("null\t").append(u.printed[ui][uV]).append("\t\t").append(u.printed[ui][uS]).append('\n');
                    q8.append("null\t").append(u.printed[ui][uV]).append("\t\t").append(u.printed[ui][uS]).append('\n');
                }
                if (!uMatchedKS[ui]) {
                    q9.append("null\t").append(u.printed[ui][uV]).append('\n');
                }
            }
            assertBatchJoinUnordered("SELECT t.id, u.v, t.s, u.s FROM t JOIN u ON t.k = u.k", q1.toString(), null);
            assertBatchJoinUnordered("SELECT t.id, u.v, t.ts FROM t JOIN u ON t.k = u.k", q2.toString(), null);
            assertBatchJoinUnordered("SELECT t.id, u.v, t.s, u.s FROM t LEFT JOIN u ON t.k = u.k", q3.toString(), null);
            assertBatchJoinUnordered("SELECT t.id, u.v, t.ts FROM t LEFT JOIN u ON t.k = u.k", q4.toString(), "ts");
            assertBatchJoinUnordered("SELECT t.id, u.v FROM t LEFT JOIN u ON t.k = u.k AND t.s = u.s", q5.toString(), null);
            assertBatchJoinUnordered("SELECT u.v, t.id FROM u LEFT JOIN t ON t.k = u.k", q6.toString(), null);
            assertBatchJoinUnordered("SELECT t.id, u.v, t.s, u.s FROM t RIGHT JOIN u ON t.k = u.k", q7.toString(), null);
            assertBatchJoinUnordered("SELECT t.id, u.v, t.s, u.s FROM t FULL JOIN u ON t.k = u.k", q8.toString(), null);
            assertBatchJoinUnordered("SELECT t.id, u.v FROM t FULL JOIN u ON t.k = u.k AND t.s = u.s", q9.toString(), null);
            assertBatchJoinUnordered("SELECT u.v, t.id FROM u RIGHT JOIN t ON t.k = u.k", q10.toString(), null);
            // every slave row matches, so the output is the probe output alone
            assertBatchJoinUnordered("SELECT t.id, u.v FROM t RIGHT JOIN (SELECT * FROM u WHERE k < 9) u ON t.k = u.k", q11.toString(), null);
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
            final int[][] aRows = new int[9][];
            for (int x = 1; x <= 9; x++) {
                aRows[x - 1] = new int[]{x, x % 4, x % 3 == 0 ? Numbers.INT_NULL : x % 5};
            }
            final int[][] bRows = new int[14][];
            final List<int[]> bNonNullList = new ArrayList<>();
            for (int x = 1; x <= 14; x++) {
                final int k = x % 4 == 0 ? Numbers.INT_NULL : x % 6;
                bRows[x - 1] = new int[]{x + 100, x % 3, k};
                if (k != Numbers.INT_NULL) {
                    bNonNullList.add(bRows[x - 1]);
                }
            }
            final int[][] bNonNull = bNonNullList.toArray(new int[0][]);
            final int[][] cRows = new int[8][];
            for (int x = 1; x <= 8; x++) {
                cRows[x - 1] = new int[]{x + 200, x == 7 ? Numbers.INT_NULL : x % 6};
            }
            final int[][] emptyRows = new int[0][];
            final String[] residuals = {"b.x > 1", "a.x > 1", "a.x > 1 AND b.x > 1", "b.x > a.x", "a.x > 1 OR a.id = 2", "b.x = 0 OR a.x = 3"};
            for (String kind : new String[]{"LEFT", "RIGHT", "FULL"}) {
                for (int ri = 0; ri < residuals.length; ri++) {
                    final String sql = "SELECT a.id, b.id, c.id FROM a " + kind + " JOIN b ON " + residuals[ri] + " JOIN c ON a.w = c.k AND b.k = c.k";
                    assertBatchUnordered(sql, outerResidualJoinC(aRows, bRows, cRows, kind, ri));
                    // no slave row, then no master row
                    final String noB = outerResidualJoinC(aRows, emptyRows, cRows, kind, ri);
                    assertBatchUnordered(sql.replace(" JOIN b ON", " JOIN z b ON"), noB);
                    assertBatchUnordered(sql.replace(" JOIN b ON", " JOIN (SELECT * FROM b WHERE id < 0) b ON"), noB);
                    // no slave row has NULL keys, so a master row with NULL keys has partners only by the ON residual
                    assertBatchUnordered(sql.replace(" JOIN b ON", " JOIN (SELECT * FROM b WHERE k IS NOT NULL) b ON"),
                            outerResidualJoinC(aRows, bNonNull, cRows, kind, ri));
                    assertBatchUnordered(sql.replace("FROM a ", "FROM z a "), outerResidualJoinC(emptyRows, bRows, cRows, kind, ri));
                }
            }
            // the master is smaller, so the FULL join hashes it at execution
            execute("INSERT INTO b SELECT (x + 300)::int, (x % 3)::int, (x % 6)::int FROM long_sequence(30)");
            final int[][] bBig = new int[44][];
            System.arraycopy(bRows, 0, bBig, 0, 14);
            for (int x = 1; x <= 30; x++) {
                bBig[14 + x - 1] = new int[]{x + 300, x % 3, x % 6};
            }
            for (int ri = 0; ri < residuals.length; ri++) {
                assertBatchUnordered("SELECT a.id, b.id, c.id FROM a FULL JOIN b ON " + residuals[ri] + " JOIN c ON a.w = c.k AND b.k = c.k",
                        outerResidualJoinC(aRows, bBig, cRows, "FULL", ri));
            }
        });
    }

    @Test
    public void testJoinOfSubqueriesFunctionsAndUnions() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x::int id, x % 10 k, rnd_symbol('p', 'q', 'r') s, timestamp_sequence('2024-01-01', 600_000_000) ts FROM long_sequence(500)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u AS (SELECT x % 10 k, x * 7 v, rnd_symbol('p', 'q', 'z') s FROM long_sequence(40))");
            final TableData t = TableData.read(engine, "t");
            final TableData u = TableData.read(engine, "u");
            final int tS = t.col("s"), uS = u.col("s");
            final StringBuilder q1 = new StringBuilder("id\tc\n");
            final StringBuilder q2 = new StringBuilder("id\tx\n");
            final StringBuilder q3 = new StringBuilder("x\tid\n");
            final StringBuilder q4 = new StringBuilder("id\tv\n");
            final StringBuilder q5 = new StringBuilder("id\tv\n");
            final StringBuilder q11 = new StringBuilder("id\tv\n");
            final StringBuilder q12 = new StringBuilder("id\tv\ts\n");
            final StringBuilder q14 = new StringBuilder("id\tp\tcs\n");
            final long[] sumVByK = new long[10];
            final TreeMap<String, Long> sCounts = new TreeMap<>();
            for (int id = 1; id <= 500; id++) {
                final int k = id % 10;
                final String ts = t.printed[id - 1][tS];
                q1.append(id).append("\t4\n");
                if (k >= 1 && k <= 5) {
                    q2.append(id).append('\t').append(k).append('\n');
                }
                if (k == 3 || k == 6 || k == 9) {
                    q3.append(k / 3).append('\t').append(id).append('\n');
                }
                int sMatches = 0;
                for (int ux = 1; ux <= 40; ux++) {
                    final int uk = ux % 10;
                    final long uv = ux * 7L;
                    final String us = u.printed[ux - 1][uS];
                    if (uk == k) {
                        sumVByK[k] += uv;
                        if (uv < 100 || uv > 200) {
                            q4.append(id).append('\t').append(uv).append('\n');
                        }
                        if (id < 50 || id > 480) {
                            q5.append(id).append('\t').append(uv).append('\n');
                        }
                        if (id >= 489 && ux <= 15) {
                            q11.append(id).append('\t').append(uv).append('\n');
                        }
                        if (ts.equals(us)) {
                            sMatches++;
                        }
                        if (uv % 3 == 1) {
                            q14.append(id).append('\t').append(id * uv).append('\t').append(ts).append(us).append('\n');
                        }
                    }
                    if (id % 4 == 0 && k + 1 == uk && ts.equals(us)) {
                        q12.append(id).append('\t').append(uv).append('\t').append(us).append('\n');
                    }
                }
                sCounts.merge(ts, (long) Math.max(1, sMatches), Long::sum);
            }
            final StringBuilder q6 = new StringBuilder("k\tc\ts\n");
            for (int k = 0; k < 10; k++) {
                q6.append(k).append("\t200\t").append(sumVByK[k]).append('\n');
            }
            final StringBuilder q13 = new StringBuilder("s\tc\n");
            for (Map.Entry<String, Long> e : sCounts.entrySet()) {
                q13.append(e.getKey()).append('\t').append(e.getValue()).append('\n');
            }
            assertBatchJoinUnordered("SELECT t.id, g.c FROM t JOIN (SELECT k, count() c FROM u) g ON t.k = g.k", q1.toString(), null);
            assertBatchJoinUnordered("SELECT t.id, l.x FROM t JOIN long_sequence(5) l ON t.k = l.x", q2.toString(), null);
            assertBatchJoinUnordered("SELECT l.x, t.id FROM long_sequence(20) l JOIN t ON t.k = l.x * 3", q3.toString(), null);
            assertBatchJoinUnordered("SELECT t.id, w.v FROM t JOIN (SELECT k, v FROM u WHERE v < 100 UNION ALL SELECT k, v FROM u WHERE v > 200) w ON t.k = w.k", q4.toString(), null);
            assertBatchJoinUnordered("SELECT w.id, u.v FROM (SELECT id, k FROM t WHERE id < 50 UNION ALL SELECT id, k FROM t WHERE id > 480) w LEFT JOIN u ON w.k = u.k", q5.toString(), null);
            assertBatch("SELECT t.k, count() c, sum(u.v) s FROM t JOIN u ON t.k = u.k ORDER BY t.k", q6.toString(), null);
            assertBatch("SELECT t.id, u.v FROM t JOIN u ON t.k = u.k ORDER BY u.v DESC, t.id LIMIT 7",
                    "id\tv\n10\t280\n20\t280\n30\t280\n40\t280\n50\t280\n60\t280\n70\t280\n", null);
            assertBatch("SELECT t.id, u.v FROM t JOIN u ON t.k = u.k ORDER BY t.id, u.v LIMIT -5",
                    "id\tv\n499\t273\n500\t70\n500\t140\n500\t210\n500\t280\n", null);
            assertBatch("SELECT * FROM (SELECT t.id, u.v FROM t JOIN u ON t.k = u.k ORDER BY t.id, u.v) LIMIT 3, 9",
                    "id\tv\n1\t217\n2\t14\n2\t84\n2\t154\n2\t224\n3\t21\n", null);
            assertBatch("SELECT count() FROM (SELECT t.id FROM t JOIN u ON t.k = u.k LIMIT 25)", "count\n25\n", null);
            assertBatchJoinUnordered("SELECT t.id, u.v FROM (SELECT * FROM t ORDER BY id DESC LIMIT 12) t JOIN (SELECT * FROM u ORDER BY v LIMIT 15) u ON t.k = u.k", q11.toString(), null);
            assertBatchJoinUnordered("WITH q AS (SELECT id, k + 1 k1, s FROM t WHERE id % 4 = 0) SELECT q.id, u.v, u.s FROM q JOIN u ON q.k1 = u.k AND q.s = u.s", q12.toString(), null);
            assertBatch("SELECT s, count() c FROM (SELECT t.s, u.v FROM t LEFT JOIN u ON t.k = u.k AND t.s = u.s) ORDER BY s", q13.toString(), null);
            assertBatchJoinUnordered("SELECT t.id, t.id * u.v p, concat(t.s, u.s) cs FROM t JOIN u ON t.k = u.k WHERE u.v % 3 = 1", q14.toString(), null);
        });
    }

    @Test
    public void testJoinOnResidualOfOuterJoins() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x::int id, (x % 7)::int k, rnd_int(0, 20, 2) a, timestamp_sequence('2024-01-01', 600_000_000) ts FROM long_sequence(400)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u AS (SELECT (x * 10)::int v, (x % 9)::int k, rnd_int(0, 20, 2) b FROM long_sequence(150))");
            final TableData t = TableData.read(engine, "t");
            final TableData u = TableData.read(engine, "u");
            final int tId = t.col("id"), tK = t.col("k"), tA = t.col("a");
            final int uV = u.col("v"), uK = u.col("k"), uB = u.col("b");
            final String[] residuals = {"u.b > 10", "t.a > 10", "t.a > u.b", "t.a + u.b = 20 OR u.b IS NULL", "1 = 2", "t.a IS NULL"};
            for (int ri = 0; ri < residuals.length; ri++) {
                final String residual = residuals[ri];
                final StringBuilder left = new StringBuilder("id\tv\ta\tb\n");
                final StringBuilder right = new StringBuilder("id\tv\ta\tb\n");
                final StringBuilder full = new StringBuilder("id\tv\ta\tb\n");
                final StringBuilder inner = new StringBuilder("id\tv\n");
                final boolean[] uMatched = new boolean[u.rowCount];
                for (int ti = 0; ti < t.rowCount; ti++) {
                    final int tk = t.getInt(ti, tK);
                    final boolean tNull = t.isNull[ti][tA];
                    final int ta = t.getInt(ti, tA);
                    boolean tMatched = false;
                    for (int ui = 0; ui < u.rowCount; ui++) {
                        final boolean eq = tk == u.getInt(ui, uK);
                        if (!eq && ri != 3) {
                            continue;
                        }
                        final boolean uNull = u.isNull[ui][uB];
                        final int ub = u.getInt(ui, uB);
                        final boolean pass = switch (ri) {
                            case 0 -> !uNull && ub > 10;
                            case 1 -> !tNull && ta > 10;
                            case 2 -> !tNull && !uNull && ta > ub;
                            // AND binds tighter than OR: (t.k = u.k AND t.a + u.b = 20) OR u.b IS NULL
                            case 3 -> (eq && !tNull && !uNull && ta + ub == 20) || uNull;
                            case 4 -> false;
                            case 5 -> tNull;
                            default -> throw new AssertionError();
                        };
                        if (pass) {
                            final String row4 = t.printed[ti][tId] + "\t" + u.printed[ui][uV] + "\t" + t.printed[ti][tA] + "\t" + u.printed[ui][uB] + "\n";
                            left.append(row4);
                            right.append(row4);
                            full.append(row4);
                            inner.append(t.printed[ti][tId]).append('\t').append(u.printed[ui][uV]).append('\n');
                            tMatched = true;
                            uMatched[ui] = true;
                        }
                    }
                    if (!tMatched) {
                        final String row4 = t.printed[ti][tId] + "\tnull\t" + t.printed[ti][tA] + "\tnull\n";
                        left.append(row4);
                        full.append(row4);
                    }
                }
                for (int ui = 0; ui < u.rowCount; ui++) {
                    if (!uMatched[ui]) {
                        final String row4 = "null\t" + u.printed[ui][uV] + "\tnull\t" + u.printed[ui][uB] + "\n";
                        right.append(row4);
                        full.append(row4);
                    }
                }
                assertBatchJoinUnordered("SELECT t.id, u.v, t.a, u.b FROM t LEFT JOIN u ON t.k = u.k AND " + residual, left.toString(), null);
                assertBatchUnordered("SELECT t.id, u.v, t.a, u.b FROM t RIGHT JOIN u ON t.k = u.k AND " + residual, right.toString());
                assertBatchUnordered("SELECT t.id, u.v, t.a, u.b FROM t FULL JOIN u ON t.k = u.k AND " + residual, full.toString());
                assertBatchJoinUnordered("SELECT t.id, u.v FROM t JOIN u ON t.k = u.k AND " + residual, inner.toString(), null);
            }
            // a WHERE filter does not turn a joined pair into an unmatched row
            final StringBuilder qWhere1 = new StringBuilder("id\tv\tb\n");
            final StringBuilder qWhere2 = new StringBuilder("id\tv\n");
            final boolean[] uMatched2 = new boolean[u.rowCount];
            for (int ti = 0; ti < t.rowCount; ti++) {
                final int tk = t.getInt(ti, tK);
                final boolean tNull = t.isNull[ti][tA];
                final int ta = t.getInt(ti, tA);
                boolean m1 = false, m2 = false;
                for (int ui = 0; ui < u.rowCount; ui++) {
                    if (tk != u.getInt(ui, uK)) {
                        continue;
                    }
                    m1 = true;
                    final boolean uNull = u.isNull[ui][uB];
                    final int ub = u.getInt(ui, uB);
                    if (uNull || ub > 5) {
                        qWhere1.append(t.printed[ti][tId]).append('\t').append(u.printed[ui][uV]).append('\t').append(u.printed[ui][uB]).append('\n');
                    }
                    if (!tNull && !uNull && ta > ub) {
                        m2 = true;
                        uMatched2[ui] = true;
                    }
                }
                if (!m1) {
                    qWhere1.append(t.printed[ti][tId]).append("\tnull\tnull\n");
                }
                if (!m2) {
                    qWhere2.append(t.printed[ti][tId]).append("\tnull\n");
                }
            }
            for (int ui = 0; ui < u.rowCount; ui++) {
                if (!uMatched2[ui]) {
                    qWhere2.append("null\t").append(u.printed[ui][uV]).append('\n');
                }
            }
            assertBatchJoinUnordered("SELECT t.id, u.v, u.b FROM t LEFT JOIN u ON t.k = u.k WHERE u.b > 5 OR u.b IS NULL", qWhere1.toString(), null);
            assertBatchUnordered("SELECT t.id, u.v FROM t FULL JOIN u ON t.k = u.k AND t.a > u.b WHERE t.id IS NULL OR u.v IS NULL", qWhere2.toString());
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
            final StringBuilder expected = new StringBuilder("v\tv1\n");
            for (int v = 1; v <= 5_000; v++) {
                expected.append(v).append('\t').append(v).append('\n');
            }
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
            final StringBuilder expected = new StringBuilder("id\tv\n");
            for (int id = 1; id <= 10_000; id++) {
                expected.append(id).append('\t').append(id % 2 == 1 ? "21" : "null").append('\n');
            }
            for (String sql : queries) {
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
            final TableData a = TableData.read(engine, "all_types");
            final TableData b = TableData.read(engine, "b");
            final int aTs = a.col("ts"), aInt = a.col("a_int");
            final int bTs = b.col("ts"), bInt = b.col("a_int"), bVc = b.col("a_varchar"), bSym = b.col("a_symbol"), bLong = b.col("a_long");
            final StringBuilder bColsHeader = new StringBuilder("ts");
            final StringBuilder bNullSb = new StringBuilder();
            for (int c = 0; c < b.colNames.length; c++) {
                bColsHeader.append('\t').append("ts".equals(b.colNames[c]) ? "ts1" : b.colNames[c]);
                if (c > 0) {
                    bNullSb.append('\t');
                }
                bNullSb.append(TableData.nullPrinted(b.colTypes[c]));
            }
            final String headerAB = bColsHeader + "\n";
            final String headerABK = bColsHeader + "\tk\n";
            final String bNullRow = bNullSb.toString();
            final StringBuilder aColsHeader = new StringBuilder("ts");
            for (int c = 0; c < a.colNames.length; c++) {
                aColsHeader.append('\t').append("ts".equals(a.colNames[c]) ? "ts1" : a.colNames[c]);
            }
            final String headerBA = aColsHeader + "\n";
            final Map<Integer, IntList> bByInt = new HashMap<>();
            final long[] bTsArr = new long[b.rowCount];
            final Object[] bIntKeys = new Object[b.rowCount];
            for (int rb = 0; rb < b.rowCount; rb++) {
                bByInt.computeIfAbsent(b.getInt(rb, bInt), _ -> new IntList()).add(rb);
                bTsArr[rb] = b.getLong(rb, bTs);
                bIntKeys[rb] = b.joinKey(rb, bInt);
            }
            final long[] aTsArr = new long[a.rowCount];
            final Object[] aIntKeys = new Object[a.rowCount];
            final Map<Integer, IntList> aByInt = new HashMap<>();
            final StringBuilder expLeft = new StringBuilder(headerAB);
            final StringBuilder expEmpty = new StringBuilder(headerAB);
            long fullCount = 0, fullVc = 0, fullSym = 0, fullLongSum = 0;
            boolean fullHasLong = false;
            for (int ra = 0; ra < a.rowCount; ra++) {
                final int ak = a.getInt(ra, aInt);
                aByInt.computeIfAbsent(ak, _ -> new IntList()).add(ra);
                aTsArr[ra] = a.getLong(ra, aTs);
                aIntKeys[ra] = a.joinKey(ra, aInt);
                expEmpty.append(a.printed[ra][aTs]).append('\t').append(bNullRow).append('\n');
                final IntList matches = bByInt.get(ak);
                if (matches != null) {
                    for (int i = 0, n = matches.size(); i < n; i++) {
                        final int rb = matches.getQuick(i);
                        expLeft.append(a.printed[ra][aTs]).append('\t').append(b.printRow(rb)).append('\n');
                        fullCount++;
                        if (!b.isNull[rb][bVc]) {
                            fullVc++;
                        }
                        if (!b.isNull[rb][bSym]) {
                            fullSym++;
                        }
                        if (!b.isNull[rb][bLong]) {
                            fullLongSum += b.getLong(rb, bLong);
                            fullHasLong = true;
                        }
                    }
                } else {
                    expLeft.append(a.printed[ra][aTs]).append('\t').append(bNullRow).append('\n');
                    fullCount++;
                }
            }
            final int[] asofM = asofJoinMatches(aTsArr, aIntKeys, bTsArr, bIntKeys, false, -1);
            final int[] ltM = asofJoinMatches(aTsArr, aIntKeys, bTsArr, bIntKeys, true, -1);
            final StringBuilder expAsof = new StringBuilder(headerABK);
            final StringBuilder expLt = new StringBuilder(headerABK);
            for (int ra = 0; ra < a.rowCount; ra++) {
                final int rAsof = asofM[ra];
                expAsof.append(a.printed[ra][aTs]).append('\t')
                        .append(rAsof >= 0 ? b.printRow(rAsof) + "\t" + b.printed[rAsof][bInt] : bNullRow + "\tnull").append('\n');
                final int rLt = ltM[ra];
                expLt.append(a.printed[ra][aTs]).append('\t')
                        .append(rLt >= 0 ? b.printRow(rLt) + "\t" + b.printed[rLt][bInt] : bNullRow + "\tnull").append('\n');
            }
            final StringBuilder expSplice = new StringBuilder(headerABK);
            for (int[] pair : spliceJoinPairs(aTsArr, aIntKeys, bTsArr, bIntKeys)) {
                expSplice.append(pair[0] >= 0 ? a.printed[pair[0]][aTs] : "").append('\t')
                        .append(pair[1] >= 0 ? b.printRow(pair[1]) + "\t" + b.printed[pair[1]][bInt] : bNullRow + "\tnull").append('\n');
            }
            assertParallelBatchUnordered(compiler, context, "SELECT a.ts, b.* FROM all_types a LEFT JOIN b ON a.a_int = b.a_int", expLeft);
            assertParallelBatchUnordered(compiler, context, "SELECT a.ts, b.* FROM all_types a LEFT JOIN (b WHERE a_int > 5_000) b ON a.a_int = b.a_int", expEmpty);
            assertParallelBatchOrdered(compiler, context, "SELECT a.ts, b.* FROM all_types a ASOF JOIN (SELECT *, a_int + 0 k FROM b) b ON (a_int)", expAsof);
            assertParallelBatchOrdered(compiler, context, "SELECT a.ts, b.* FROM all_types a LT JOIN (SELECT *, a_int + 0 k FROM b) b ON (a_int)", expLt);
            assertParallelBatchOrdered(compiler, context, "SELECT a.ts, b.* FROM all_types a SPLICE JOIN (SELECT *, a_int + 0 k FROM b) b ON (a_int)", expSplice);
            // the unmatched rows of b hold NULL in every column of the probing input; the engines order the rows of a
            // RIGHT join with keys of several rows each differently, so the query orders them
            final StringBuilder expRight = new StringBuilder(headerBA);
            for (int rb = 0; rb < b.rowCount; rb++) {
                final IntList matches = aByInt.get(b.getInt(rb, bInt));
                for (int i = 0, n = matches.size(); i < n; i++) {
                    expRight.append(b.printed[rb][bTs]).append('\t').append(a.printRow(matches.getQuick(i))).append('\n');
                }
            }
            assertParallelBatchOrdered(compiler, context, "SELECT b.ts, a.* FROM all_types a RIGHT JOIN b ON a.a_int = b.a_int ORDER BY b.ts, a.ts", expRight);
            assertParallelBatchOrdered(compiler, context,
                    "SELECT count(), count(b.a_varchar), count(b.a_symbol), sum(b.a_long) FROM all_types a FULL JOIN b ON a.a_int = b.a_int",
                    "count\tcount1\tcount2\tsum\n" + fullCount + "\t" + fullVc + "\t" + fullSym + "\t"
                            + (fullHasLong ? Long.toString(fullLongSum) : "null") + "\n");
        });
    }

    @Test
    public void testJoinSeveralInputs() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x::int id, (x % 6)::int k, (x % 4)::int j, timestamp_sequence('2024-01-01', 600_000_000) ts FROM long_sequence(200)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u AS (SELECT x::int k, (x * 10)::int v FROM long_sequence(5))");
            execute("CREATE TABLE w AS (SELECT x::int j, (x * 100)::int c, rnd_symbol('m', 'n') s FROM long_sequence(3))");
            execute("CREATE TABLE y AS (SELECT x::int c, rnd_varchar('e', 'f') e FROM long_sequence(400))");
            final TableData wData = TableData.read(engine, "w");
            final TableData yData = TableData.read(engine, "y");
            final int wS = wData.col("s"), yE = yData.col("e");
            final long t0 = parseMicros("2024-01-01T00:00:00.000000Z");
            final StringBuilder q1 = new StringBuilder("id\tv\tc\n");
            final StringBuilder q2 = new StringBuilder("id\tv\tc\tts\n");
            final StringBuilder q3 = new StringBuilder("id\tv\tc\te\n");
            final StringBuilder q4 = new StringBuilder("id\tv\tc\n");
            final StringBuilder q5 = new StringBuilder("id\tv\tc\n");
            final StringBuilder q6 = new StringBuilder("id\tv\ts\n");
            final StringBuilder q7 = new StringBuilder("id\tid1\n");
            final StringBuilder q8 = new StringBuilder("id\tv\tc\n");
            final StringBuilder q9 = new StringBuilder("id\tv\tc\n");
            final Map<String, Long> q10Map = new LinkedHashMap<>();
            for (int id = 1; id <= 200; id++) {
                final int k = id % 6;
                final int j = id % 4;
                final String uv = k != 0 ? Integer.toString(k * 10) : "null";
                final String wc = j != 0 ? Integer.toString(j * 100) : "null";
                q2.append(id).append('\t').append(uv).append('\t').append(wc).append('\t')
                        .append(formatTimestamp(t0 + (id - 1L) * 600_000_000L)).append('\n');
                q9.append(id).append('\t').append(uv).append('\t').append(wc).append('\n');
                if (k != 0) {
                    final int uvi = k * 10;
                    for (int wj = 1; wj <= 3; wj++) {
                        if (uvi + wj * 100 > 220) {
                            q4.append(id).append('\t').append(uvi).append('\t').append(wj * 100).append('\n');
                        }
                    }
                    if (j != 0) {
                        final int wci = j * 100;
                        q1.append(id).append('\t').append(uvi).append('\t').append(wci).append('\n');
                        q3.append(id).append('\t').append(uvi).append('\t').append(wci).append('\t').append(yData.printed[wci - 1][yE]).append('\n');
                        if (id + uvi > wci) {
                            q5.append(id).append('\t').append(uvi).append('\t').append(wci).append('\n');
                        }
                        q6.append(id).append('\t').append(uvi).append('\t').append(wData.printed[j - 1][wS]).append('\n');
                        if (uvi > 20) {
                            q8.append(id).append('\t').append(uvi).append('\t').append(wci).append('\n');
                        }
                        q10Map.merge(uvi + "\t" + wci, 1L, Long::sum);
                    }
                }
                if (id >= 3) {
                    q7.append(id).append('\t').append(id - 1).append('\n');
                }
            }
            final StringBuilder q10 = new StringBuilder("v\tc1\tc\n");
            for (Map.Entry<String, Long> e : q10Map.entrySet()) {
                q10.append(e.getKey()).append('\t').append(e.getValue()).append('\n');
            }
            assertBatchJoinUnordered("SELECT t.id, u.v, w.c FROM t JOIN u ON t.k = u.k JOIN w ON t.j = w.j", q1.toString(), null);
            assertBatchJoinUnordered("SELECT t.id, u.v, w.c, t.ts FROM t LEFT JOIN u ON t.k = u.k LEFT JOIN w ON t.j = w.j", q2.toString(), "ts");
            assertBatchJoinUnordered("SELECT t.id, u.v, w.c, y.e FROM t JOIN u ON t.k = u.k JOIN w ON t.j = w.j JOIN y ON w.c = y.c", q3.toString(), null);
            assertBatchJoinUnordered("SELECT t.id, u.v, w.c FROM t JOIN u ON t.k = u.k CROSS JOIN w WHERE u.v + w.c > 220", q4.toString(), null);
            assertBatchJoinUnordered("SELECT t.id, u.v, w.c FROM t JOIN u ON t.k = u.k JOIN w ON t.j = w.j WHERE t.id + u.v > w.c", q5.toString(), null);
            assertBatchJoinUnordered("SELECT x.id, x.v, w.s FROM (SELECT t.id, t.j, u.v FROM t JOIN u ON t.k = u.k) x JOIN w ON x.j = w.j", q6.toString(), null);
            assertBatchJoinUnordered("SELECT a.id, b.id FROM t a JOIN t b ON a.id = b.id + 1 JOIN t c ON b.id = c.id + 1", q7.toString(), null);
            assertBatchUnordered("SELECT t.id, u.v, w.c FROM t LEFT JOIN u ON t.k = u.k RIGHT JOIN w ON t.j = w.j AND u.v > 20", q8.toString());
            assertBatchUnordered("SELECT t.id, u.v, w.c FROM t FULL JOIN u ON t.k = u.k FULL JOIN w ON t.j = w.j", q9.toString());
            assertBatchUnordered("SELECT u.v, w.c, count() c FROM t JOIN u ON t.k = u.k JOIN w ON t.j = w.j", q10.toString());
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
            final StringBuilder expected = new StringBuilder("id\tw\tv\n");
            for (long id = 1; id <= 80_000; id++) {
                final long k = id % 1_000;
                if (k > 0 && k % 6 == 0) {
                    expected.append(id).append('\t').append(id % 7).append('\t').append(k / 3).append('\n');
                }
            }
            TestUtils.assertEquals(expected, printRows(compiler, context, query, QueryEngine.BATCH));
        });
    }

    @Test
    public void testJoinSubqueriesAndReorderedCrossInput() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u (ts TIMESTAMP, a INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('2024-01-01', 1), ('2024-01-02', 2), ('2024-01-03', 2), ('2024-01-04', 3)");
            execute("INSERT INTO u VALUES ('2024-01-01', 2), ('2024-01-02', 3), ('2024-01-03', 3), ('2024-01-04', 4)");
            final StringBuilder q1 = new StringBuilder("a\ta1\ta2\n");
            for (int x : new int[]{2, 3, 3, 4}) {
                q1.append("2\t2\t").append(x).append('\n');
                q1.append("2\t2\t").append(x).append('\n');
                q1.append("3\t3\t").append(x).append('\n');
                q1.append("3\t3\t").append(x).append('\n');
            }
            q1.append("null\t4\tnull\n");
            assertBatchJoinUnordered("SELECT t.a, u.a, x.a FROM t CROSS JOIN u x RIGHT JOIN u ON t.a = u.a", q1.toString(), null);
            assertBatchUnordered("SELECT t.a, x.n FROM t JOIN (SELECT a, row_number() OVER () n FROM u) x ON t.a = x.a",
                    "a\tn\n2\t1\n2\t1\n3\t2\n3\t3\n");
            assertBatchUnordered("SELECT t.a, x.n FROM t JOIN u ON t.a = u.a JOIN (SELECT a, row_number() OVER () n FROM u) x ON t.a = x.a",
                    "a\tn\n2\t1\n2\t1\n3\t2\n3\t2\n3\t3\n3\t3\n");
            assertBatch("SELECT t.a FROM t JOIN u ON t.a = u.a WHERE t.a > (SELECT min(a) FROM u)",
                    "a\n3\n3\n", null);
            assertBatch("SELECT t.a, u.a FROM t LEFT JOIN u ON t.a = u.a WHERE coalesce(u.a, 0) + t.a > (SELECT min(a) FROM u)",
                    "a\ta1\n2\t2\n2\t2\n3\t3\n3\t3\n", null);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                // an ON residual that fails to compile fails after both inputs are generated
                final String invalidRegex = "SELECT t.a FROM t LEFT JOIN u ON t.a = u.a AND u.a::string ~ '['";
                assertException(invalidRegex, invalidRegex.indexOf("["), "Unclosed character class");
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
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
            final TableData t = TableData.read(engine, "t");
            final TableData u = TableData.read(engine, "u");
            final TableData ind = TableData.read(engine, "i");
            final TableData nul = TableData.read(engine, "n");
            final int tId = 0, tS = 1, tV = 2;
            final int uId = 0, uS = 1, uStr = 2;
            final int iId = 0, iS = 1;
            final int nId = 0, nS = 1;
            final StringBuilder q1 = new StringBuilder("id\tid1\n");
            final StringBuilder q2 = new StringBuilder("id\tid1\n");
            final StringBuilder q3 = new StringBuilder("id\tid1\n");
            final StringBuilder q4 = new StringBuilder("id\tid1\n");
            final StringBuilder q5 = new StringBuilder("id\tid1\n");
            final StringBuilder q14 = new StringBuilder("id\tid1\n");
            final StringBuilder q15 = new StringBuilder("id\tid1\ts\n");
            final Map<String, Long> q16Map = new LinkedHashMap<>();
            final boolean[] uMatchedTs = new boolean[u.rowCount];
            for (int ti = 0; ti < t.rowCount; ti++) {
                boolean matchedU = false;
                for (int ui = 0; ui < u.rowCount; ui++) {
                    if (Objects.equals(t.joinKey(ti, tS), u.joinKey(ui, uS))) {
                        q1.append(t.printed[ti][tId]).append('\t').append(u.printed[ui][uId]).append('\n');
                        q2.append(t.printed[ti][tId]).append('\t').append(u.printed[ui][uId]).append('\n');
                        q14.append(u.printed[ui][uId]).append('\t').append(t.printed[ti][tId]).append('\n');
                        q15.append(t.printed[ti][tId]).append('\t').append(u.printed[ui][uId]).append('\t').append(u.printed[ui][uS]).append('\n');
                        q16Map.merge(t.printed[ti][tS] + "\t" + u.printed[ui][uS], 1L, Long::sum);
                        matchedU = true;
                        uMatchedTs[ui] = true;
                    }
                    if (Objects.equals(t.joinKey(ti, tS), u.joinKey(ui, uStr))) {
                        q3.append(t.printed[ti][tId]).append('\t').append(u.printed[ui][uId]).append('\n');
                    }
                    if (Objects.equals(t.joinKey(ti, tV), u.joinKey(ui, uS))) {
                        q4.append(t.printed[ti][tId]).append('\t').append(u.printed[ui][uId]).append('\n');
                    }
                    if (Objects.equals(t.joinKey(ti, tV), u.joinKey(ui, uStr))) {
                        q5.append(t.printed[ti][tId]).append('\t').append(u.printed[ui][uId]).append('\n');
                    }
                }
                if (!matchedU) {
                    q2.append(t.printed[ti][tId]).append("\tnull\n");
                    q15.append(t.printed[ti][tId]).append("\tnull\t\n");
                }
            }
            for (int ui = 0; ui < u.rowCount; ui++) {
                if (!uMatchedTs[ui]) {
                    q15.append("null\t").append(u.printed[ui][uId]).append('\t').append(u.printed[ui][uS]).append('\n');
                    q16Map.merge("\t" + u.printed[ui][uS], 1L, Long::sum);
                }
            }
            final StringBuilder q6 = new StringBuilder("id\tid1\n");
            final StringBuilder q7 = new StringBuilder("id\tid1\n");
            for (int ii = 0; ii < ind.rowCount; ii++) {
                boolean matchedT100 = false;
                for (int ti = 0; ti < t.rowCount; ti++) {
                    if (Objects.equals(t.joinKey(ti, tS), ind.joinKey(ii, iS))) {
                        q6.append(t.printed[ti][tId]).append('\t').append(ind.printed[ii][iId]).append('\n');
                        if (t.getInt(ti, tId) < 100) {
                            q7.append(ind.printed[ii][iId]).append('\t').append(t.printed[ti][tId]).append('\n');
                            matchedT100 = true;
                        }
                    }
                }
                if (!matchedT100) {
                    q7.append(ind.printed[ii][iId]).append("\tnull\n");
                }
            }
            final StringBuilder q8 = new StringBuilder("id\tid1\n");
            final StringBuilder q9 = new StringBuilder("id\tid1\n");
            final StringBuilder q10 = new StringBuilder("id\tid1\n");
            final StringBuilder q11 = new StringBuilder("id\tid1\n");
            for (int ti = 0; ti < t.rowCount; ti++) {
                if (t.isNull[ti][tS]) {
                    for (int ni = 0; ni < nul.rowCount; ni++) {
                        q8.append(t.printed[ti][tId]).append('\t').append(nul.printed[ni][nId]).append('\n');
                        q9.append(t.printed[ti][tId]).append('\t').append(nul.printed[ni][nId]).append('\n');
                    }
                } else {
                    q9.append(t.printed[ti][tId]).append("\tnull\n");
                }
            }
            for (int ni = 0; ni < nul.rowCount; ni++) {
                boolean matchedT = false;
                for (int ti = 0; ti < t.rowCount; ti++) {
                    if (Objects.equals(t.joinKey(ti, tS), nul.joinKey(ni, nS))) {
                        q10.append(nul.printed[ni][nId]).append('\t').append(t.printed[ti][tId]).append('\n');
                        matchedT = true;
                    }
                }
                if (!matchedT) {
                    q10.append(nul.printed[ni][nId]).append("\tnull\n");
                }
            }
            for (int ii = 0; ii < ind.rowCount; ii++) {
                boolean matchedN = false;
                for (int ni = 0; ni < nul.rowCount; ni++) {
                    if (Objects.equals(ind.joinKey(ii, iS), nul.joinKey(ni, nS))) {
                        q11.append(ind.printed[ii][iId]).append('\t').append(nul.printed[ni][nId]).append('\n');
                        matchedN = true;
                    }
                }
                if (!matchedN) {
                    q11.append(ind.printed[ii][iId]).append("\tnull\n");
                }
            }
            final StringBuilder q12 = new StringBuilder("id\tid1\n");
            final StringBuilder q13 = new StringBuilder("id\tid1\ts\n");
            for (int a = 0; a < t.rowCount; a++) {
                for (int b = 0; b < t.rowCount; b++) {
                    if (Objects.equals(t.joinKey(a, tS), t.joinKey(b, tS))) {
                        q12.append(t.printed[a][tId]).append('\t').append(t.printed[b][tId]).append('\n');
                        if (t.getInt(b, tId) % 5 == 0) {
                            q13.append(t.printed[a][tId]).append('\t').append(t.printed[b][tId]).append('\t').append(t.printed[b][tS]).append('\n');
                        }
                    }
                }
            }
            final StringBuilder q16 = new StringBuilder("s\ts1\tc\n");
            for (Map.Entry<String, Long> e : q16Map.entrySet()) {
                q16.append(e.getKey()).append('\t').append(e.getValue()).append('\n');
            }
            final String[][] queries = {
                    // the same text has different keys in the two dictionaries
                    {"SELECT t.id, u.id FROM t JOIN u ON t.s = u.s", q1.toString()},
                    {"SELECT t.id, u.id FROM t LEFT JOIN u ON t.s = u.s", q2.toString()},
                    {"SELECT t.id, u.id FROM t JOIN u ON t.s = u.str", q3.toString()},
                    {"SELECT t.id, u.id FROM t JOIN u ON t.v = u.s", q4.toString()},
                    {"SELECT t.id, u.id FROM t JOIN u ON t.v = u.str", q5.toString()},
                    {"SELECT t.id, i.id FROM t JOIN i ON t.s = i.s", q6.toString()},
                    {"SELECT i.id, t.id FROM i LEFT JOIN t ON t.s = i.s AND t.id < 100", q7.toString()},
                    // a dictionary without any text, on either side
                    {"SELECT t.id, n.id FROM t JOIN n ON t.s = n.s", q8.toString()},
                    {"SELECT t.id, n.id FROM t LEFT JOIN n ON t.s = n.s", q9.toString()},
                    {"SELECT n.id, t.id FROM n LEFT JOIN t ON t.s = n.s", q10.toString()},
                    {"SELECT i.id, n.id FROM i LEFT JOIN n ON i.s = n.s", q11.toString()},
                    // a self-join compares the keys of one dictionary
                    {"SELECT a.id, b.id FROM t a JOIN t b ON a.s = b.s", q12.toString()},
                    {"SELECT a.id, b.id, b.s FROM t a JOIN (SELECT * FROM t WHERE id % 5 = 0) b ON a.s = b.s", q13.toString()}
            };
            for (String[] q : queries) {
                assertBatchJoinUnordered(q[0], q[1], null);
            }
            assertBatchJoinUnordered("SELECT u.id, t.id FROM u JOIN t ON t.s = u.s", q14.toString(), null);
            assertBatchUnordered("SELECT t.id, u.id, u.s FROM t FULL JOIN u ON t.s = u.s", q15.toString());
            assertBatchUnordered("SELECT t.s, u.s, count() c FROM t RIGHT JOIN u ON t.s = u.s", q16.toString());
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
                final long[] aTs = new long[1_500];
                final Object[] aK = new Object[1_500];
                for (int x = 1; x <= 1_500; x++) {
                    aTs[x - 1] = x * 1_000_000L;
                    aK[x - 1] = x % 7;
                }
                final long[] bTs = new long[1_000];
                final Object[] bK = new Object[1_000];
                for (int y = 1; y <= 1_000; y++) {
                    bTs[y - 1] = y * 1_500_000L;
                    bK[y - 1] = y % 7;
                }
                final String[] subqueries = {"SELECT max(x) - 1_490 FROM a", "SELECT max(x) FROM a WHERE x < 0"};
                for (int sq = 0; sq < subqueries.length; sq++) {
                    final boolean hasB = sq == 0;
                    final long[] sTs = hasB ? bTs : new long[0];
                    final Object[] sK = hasB ? bK : new Object[0];
                    final int[] asofK = asofJoinMatches(aTs, aK, sTs, sK, false, -1);
                    final int[] ltK = asofJoinMatches(aTs, aK, sTs, sK, true, -1);
                    final int[] asofU = asofJoinMatches(aTs, null, sTs, null, false, -1);
                    final long[] offs = {0L, 1_000_000L, 7_000_000L};
                    final int[][] hor = horizonJoinMatches(aTs, aK, sTs, sK, offs);
                    final StringBuilder e0 = new StringBuilder("x\ty\n");
                    final StringBuilder e1 = new StringBuilder("x\ty\n");
                    final StringBuilder e2 = new StringBuilder("x\ty\n");
                    final StringBuilder e3 = new StringBuilder("x\to\ty\n");
                    final StringBuilder e4 = new StringBuilder("x\tn\tm\n");
                    for (int i = 0; i < 1_500; i++) {
                        final int x = i + 1;
                        e0.append(x).append('\t').append(asofK[i] >= 0 ? Integer.toString(asofK[i] + 1) : "null").append('\n');
                        e1.append(x).append('\t').append(ltK[i] >= 0 ? Integer.toString(ltK[i] + 1) : "null").append('\n');
                        e2.append(x).append('\t').append(asofU[i] >= 0 ? Integer.toString(asofU[i] + 1) : "null").append('\n');
                        for (int oi = 0; oi < offs.length; oi++) {
                            final int m = hor[i][oi];
                            e3.append(x).append('\t').append(offs[oi]).append('\t').append(m >= 0 ? Integer.toString(m + 1) : "null").append('\n');
                        }
                        long sumY = 0;
                        long maxY = Long.MIN_VALUE;
                        boolean hasAny = false;
                        if (hasB) {
                            final int ak = x % 7;
                            final long lo = aTs[i] - 2_000_000L;
                            final long hi = aTs[i] + 2_000_000L;
                            boolean hasAtLo = false;
                            // bTs[y-1] = y * 1_500_000L in [lo, hi]
                            final int yMin = lo <= 1_500_000L ? 1 : (int) ((lo + 1_499_999L) / 1_500_000L);
                            final int yMax = (int) Math.min(1_000L, hi / 1_500_000L);
                            for (int y = yMin; y <= yMax; y++) {
                                if (y % 7 == ak) {
                                    sumY += y;
                                    if (y > maxY) {
                                        maxY = y;
                                    }
                                    hasAny = true;
                                    if (y * 1_500_000L == lo) {
                                        hasAtLo = true;
                                    }
                                }
                            }
                            if (!hasAtLo && lo > 1_500_000L) {
                                final int yPrevMax = (int) Math.min(1_000L, (lo - 1L) / 1_500_000L);
                                final int yPrev = yPrevMax - ((yPrevMax % 7 - ak + 7) % 7);
                                if (yPrev >= 1) {
                                    sumY += yPrev;
                                    if (yPrev > maxY) {
                                        maxY = yPrev;
                                    }
                                    hasAny = true;
                                }
                            }
                        }
                        e4.append(x).append('\t').append(hasAny ? Long.toString(sumY) : "null").append('\t')
                                .append(hasAny ? Long.toString(maxY) : "null").append('\n');
                    }
                    final String[] expected = {e0.toString(), e1.toString(), e2.toString(), e3.toString(), e4.toString(), e4.toString()};
                    final String filter = "y % 9 < (" + subqueries[sq] + ")";
                    for (int ji = 0; ji < joins.length; ji++) {
                        final String sql = "SELECT * FROM (SELECT " + String.format(joins[ji], "(b WHERE " + filter + ")") + ") ORDER BY 1, 2";
                        TestUtils.assertEquals(sql, expected[ji], printRows(compiler, context, sql, QueryEngine.BATCH));
                        final String plan = explainBatch(compiler, context, sql);
                        Assert.assertFalse(plan, plan.contains("Ordered Build"));
                    }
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
                withQueryEngine(QueryEngine.BATCH, context, () ->
                        engine.execute("INSERT INTO fields SELECT ts, x, k, (r).oid FROM " + records, context)
                );
                final TableData f = TableData.read(engine, "fields");
                final int fN = f.rowCount;
                final long[] fTs = new long[fN];
                final long[] fX = new long[fN];
                final Object[] fK = new Object[fN];
                final int[] fOid = new int[fN];
                for (int i = 0; i < fN; i++) {
                    fTs[i] = f.getLong(i, 0);
                    fX[i] = f.getLong(i, 1);
                    fK[i] = f.getLong(i, 2);
                    fOid[i] = f.getInt(i, 3);
                }
                final long[] bTs = new long[1_000];
                final Object[] bK = new Object[1_000];
                for (int y = 1; y <= 1_000; y++) {
                    bTs[y - 1] = y * 1_500_000L;
                    bK[y - 1] = (long) (y % 7);
                }
                final Comparator<long[]> cmp3 = (r1, r2) -> {
                    int c = Long.compare(r1[0], r2[0]);
                    if (c != 0) return c;
                    c = Long.compare(r1[1], r2[1]);
                    return c != 0 ? c : Long.compare(r1[2], r2[2]);
                };
                for (int ji = 0; ji < joins.length; ji++) {
                    final List<long[]> out = new ArrayList<>();
                    final String header;
                    switch (ji) {
                        case 0 -> {
                            header = "y\tx\tn\n";
                            for (int[] p : spliceJoinPairs(bTs, bK, fTs, fK)) {
                                out.add(new long[]{
                                        p[0] >= 0 ? p[0] + 1L : Numbers.LONG_NULL,
                                        p[1] >= 0 ? fX[p[1]] : Numbers.LONG_NULL,
                                        p[1] >= 0 ? fOid[p[1]] : Numbers.LONG_NULL
                                });
                            }
                        }
                        case 1 -> {
                            header = "y\tx\tn\n";
                            for (int[] p : spliceJoinPairs(fTs, fK, bTs, bK)) {
                                out.add(new long[]{
                                        p[1] >= 0 ? p[1] + 1L : Numbers.LONG_NULL,
                                        p[0] >= 0 ? fX[p[0]] : Numbers.LONG_NULL,
                                        p[0] >= 0 ? fOid[p[0]] : Numbers.LONG_NULL
                                });
                            }
                        }
                        case 2 -> {
                            header = "y\tx\tn\n";
                            for (int[] p : spliceJoinPairs(bTs, null, fTs, null)) {
                                out.add(new long[]{
                                        p[0] >= 0 ? p[0] + 1L : Numbers.LONG_NULL,
                                        p[1] >= 0 ? fX[p[1]] : Numbers.LONG_NULL,
                                        p[1] >= 0 ? fOid[p[1]] : Numbers.LONG_NULL
                                });
                            }
                        }
                        case 3 -> {
                            header = "x\tn\ty\n";
                            final int[] m = asofJoinMatches(fTs, fK, bTs, bK, false, -1);
                            for (int i = 0; i < fN; i++) {
                                out.add(new long[]{fX[i], fOid[i], m[i] >= 0 ? m[i] + 1L : Numbers.LONG_NULL});
                            }
                        }
                        case 4 -> {
                            header = "y\tx\tn\to\n";
                            final long[] offs = {0L, 1_000_000L, 7_000_000L};
                            final int[][] hm = horizonJoinMatches(bTs, bK, fTs, fK, offs);
                            for (int bi = 0; bi < 1_000; bi++) {
                                for (int oi = 0; oi < offs.length; oi++) {
                                    final int fi = hm[bi][oi];
                                    out.add(new long[]{
                                            bi + 1L,
                                            fi >= 0 ? fX[fi] : Numbers.LONG_NULL,
                                            fi >= 0 ? fOid[fi] : Numbers.LONG_NULL,
                                            offs[oi]
                                    });
                                }
                            }
                        }
                        case 5, 6 -> {
                            header = "y\tn\tm\n";
                            final boolean parity = ji == 6;
                            int fWinLo = 0;
                            for (int bi = 0; bi < 1_000; bi++) {
                                final long y = bi + 1L;
                                final long bk = y % 7;
                                final long lo = bTs[bi] - 2_000_000L;
                                final long hi = bTs[bi] + 2_000_000L;
                                while (fWinLo < fN && fTs[fWinLo] < lo) {
                                    fWinLo++;
                                }
                                long sum = 0;
                                long maxX = Long.MIN_VALUE;
                                boolean hasAny = false;
                                boolean hasAtLo = false;
                                for (int fi = fWinLo; fi < fN && fTs[fi] <= hi; fi++) {
                                    if (fX[fi] % 7 == bk && (!parity || fOid[fi] % 2 == y % 2)) {
                                        sum += parity ? (long) fOid[fi] * y : fOid[fi];
                                        if (fX[fi] > maxX) {
                                            maxX = fX[fi];
                                        }
                                        hasAny = true;
                                        if (fTs[fi] == lo) {
                                            hasAtLo = true;
                                        }
                                    }
                                }
                                if (!hasAtLo) {
                                    for (int fi = fWinLo - 1; fi >= 0; fi--) {
                                        if (fX[fi] % 7 == bk && (!parity || fOid[fi] % 2 == y % 2)) {
                                            sum += parity ? (long) fOid[fi] * y : fOid[fi];
                                            if (fX[fi] > maxX) {
                                                maxX = fX[fi];
                                            }
                                            hasAny = true;
                                            break;
                                        }
                                    }
                                }
                                out.add(new long[]{y, hasAny ? sum : Numbers.LONG_NULL, hasAny ? maxX : Numbers.LONG_NULL});
                            }
                        }
                        case 7 -> {
                            header = "x\tn\tm\n";
                            int bWinLo = 0;
                            for (int fi = 0; fi < fN; fi++) {
                                final long fk = fX[fi] % 7;
                                final long oid = fOid[fi];
                                final long lo = fTs[fi] - 2_000_000L;
                                final long hi = fTs[fi] + 2_000_000L;
                                while (bWinLo < 1_000 && bTs[bWinLo] < lo) {
                                    bWinLo++;
                                }
                                long sum = 0;
                                long maxY = Long.MIN_VALUE;
                                boolean hasAny = false;
                                boolean hasAtLo = false;
                                for (int bi = bWinLo; bi < 1_000 && bTs[bi] <= hi; bi++) {
                                    final long y = bi + 1L;
                                    if (y % 7 == fk && oid % 2 == y % 2) {
                                        sum += oid * y;
                                        if (y > maxY) {
                                            maxY = y;
                                        }
                                        hasAny = true;
                                        if (bTs[bi] == lo) {
                                            hasAtLo = true;
                                        }
                                    }
                                }
                                if (!hasAtLo) {
                                    for (int bi = bWinLo - 1; bi >= 0; bi--) {
                                        final long y = bi + 1L;
                                        if (y % 7 == fk && oid % 2 == y % 2) {
                                            sum += oid * y;
                                            if (y > maxY) {
                                                maxY = y;
                                            }
                                            hasAny = true;
                                            break;
                                        }
                                    }
                                }
                                out.add(new long[]{fX[fi], hasAny ? sum : Numbers.LONG_NULL, hasAny ? maxY : Numbers.LONG_NULL});
                            }
                        }
                        case 8 -> {
                            header = "x\tn\ty\n";
                            for (int fi = 0; fi < fN; fi++) {
                                for (long y = 1; y <= 5; y++) {
                                    out.add(new long[]{fX[fi], fOid[fi], y});
                                }
                            }
                        }
                        default -> throw new AssertionError();
                    }
                    out.sort(cmp3);
                    final StringBuilder expected = new StringBuilder(header);
                    for (long[] r : out) {
                        for (int c = 0; c < r.length; c++) {
                            if (c > 0) {
                                expected.append('\t');
                            }
                            expected.append(r[c] == Numbers.LONG_NULL ? "null" : Long.toString(r[c]));
                        }
                        expected.append('\n');
                    }
                    // rows of one time come in any order
                    final String sql = "SELECT * FROM (SELECT " + joins[ji] + ") ORDER BY 1, 2, 3";
                    TestUtils.assertEquals(joins[ji], expected,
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
                    final StringBuilder expected = new StringBuilder();
                    switch (shape) {
                        case 0, 1, 3 -> {
                            expected.append("v\tv1\n");
                            for (int v = 1; v <= n; v++) {
                                expected.append(v).append('\t').append(v).append('\n');
                            }
                        }
                        case 2 -> {
                            expected.append("v\tv1\n");
                            for (int k = 0; k < n; k++) {
                                expected.append(k / 2 + 1).append('\t').append(k % 2 + 1).append('\n');
                            }
                        }
                        case 4 -> {
                            expected.append("v\tv1\n");
                            for (int v = 1; v <= n; v++) {
                                expected.append(v).append('\t').append(v <= 3 ? "null" : Integer.toString(v - 3)).append('\n');
                            }
                        }
                        case 5 -> {
                            expected.append("v\tcount\n");
                            for (int v = 1; v <= n; v++) {
                                expected.append(v).append('\t').append(v <= 3 ? 1 : 2).append('\n');
                            }
                        }
                        case 6 -> {
                            expected.append("v\n");
                            for (int v = 1; v <= n; v++) {
                                expected.append(v).append('\n');
                            }
                        }
                        case 7 -> {
                            expected.append("v\n1\n2\n");
                            for (int v = 1; v <= n - 2; v++) {
                                expected.append(v).append('\n');
                            }
                        }
                        default -> throw new AssertionError();
                    }
                    execute("INSERT INTO waiting VALUES (" + i + ")");
                    TestLatchedCounterFunctionFactory.reset(null);
                    final StringSink actual = new StringSink();
                    Assert.assertEquals(sql, waits[i] <= read ? 1 : 0, pollFilterBatches(sql, new IntList(), actual));
                    Assert.assertEquals(sql, evaluated, TestLatchedCounterFunctionFactory.getCount());
                    TestUtils.assertEquals(sql, expected, actual);
                }
            }
            // the JOIN that builds its hash table from the filtered input reads its whole input before its first row,
            // so it evaluates every row and waits beyond the LIMIT; DISTINCT stops at the row that completes the keys
            final String[][] whole = {
                    {"SELECT DISTINCT CASE WHEN " + predicate + " THEN a.k END k FROM w a LIMIT 3", "k\n0\n1\n2\n"},
                    {"SELECT a.v, b.v FROM " + filteredW + " a JOIN u b ON a.v = b.v LIMIT 3", "v\tv1\n1\t1\n2\t2\n3\t3\n"}
            };
            for (String[] shape : whole) {
                final String sql = String.format(shape[0], 4_000);
                final boolean stopsEarly = shape[0].contains("DISTINCT");
                execute("INSERT INTO waiting VALUES (0)");
                TestLatchedCounterFunctionFactory.reset(null);
                final StringSink actual = new StringSink();
                Assert.assertEquals(sql, stopsEarly ? 0 : 1, pollFilterBatches(sql, new IntList(), actual));
                Assert.assertEquals(sql, stopsEarly ? 3 : 4_999, TestLatchedCounterFunctionFactory.getCount());
                // neither promises an order of its rows
                TestUtils.assertEquals(sql, sortedRows(shape[1]), sortedRows(actual));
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

                final long t0 = parseMicros("2024-01-01T00:00:00.000000Z");
                final StringBuilder sampleExpected = new StringBuilder("ts\ts\n");
                for (int i = 0; i < 10; i++) {
                    sampleExpected.append(formatTimestamp(t0 + i * 10_000_000L)).append("\t20\n");
                }
                final String[][] cases = {
                        {asofLeftSql, "Asof Join Frame Lookup", "5",
                                "v\tf\tv1\n1\t1\t1\n1\t1\t1\n2\t1\t2\n2\t1\t2\n3\t1\t3\n3\t1\t3\n4\t1\t4\n4\t1\t4\n5\t1\t5\n5\t1\t5\n"},
                        {asofRightSql, "Asof Join", "3999",
                                "v\tv1\tf\n1\t1\t1\n2\t2\t1\n3\t3\t1\n4\t4\t1\n5\t5\t1\n6\t6\t1\n7\t7\t1\n8\t8\t1\n9\t9\t1\n10\t10\t1\n"},
                        {windowJoinSql, "Window Join", "5",
                                "v\tf\tcount\n1\t1\t1\n1\t1\t1\n2\t1\t1\n2\t1\t1\n3\t1\t1\n3\t1\t1\n4\t1\t2\n4\t1\t2\n5\t1\t2\n5\t1\t2\n"},
                        {mergeSql, "Merge Union All", "4",
                                "ts\tv\tf\n"
                                        + "2024-01-01T00:00:00.000000Z\t1\t1\n2024-01-01T00:00:00.000000Z\t1\t1\n2024-01-01T00:00:00.000000Z\t1\t0\n"
                                        + "2024-01-01T00:00:01.000000Z\t2\t1\n2024-01-01T00:00:01.000000Z\t2\t1\n2024-01-01T00:00:01.000000Z\t2\t0\n"
                                        + "2024-01-01T00:00:02.000000Z\t3\t1\n2024-01-01T00:00:02.000000Z\t3\t1\n2024-01-01T00:00:02.000000Z\t3\t0\n"
                                        + "2024-01-01T00:00:03.000000Z\t4\t1\n"},
                        {sampleSql, "Sample By", "3999", sampleExpected.toString()},
                        {fillSql, "Sample By", "3999", sampleExpected.toString()},
                };

                for (String[] testCase : cases) {
                    final String sql = testCase[0];
                    final String parentOp = testCase[1];
                    final int maxEval = Integer.parseInt(testCase[2]);

                    final String plan = explainBatch(compiler, context, sql);
                    if ("Merge Union All".equals(parentOp) || "Asof Join".equals(parentOp)) {
                        TestUtils.assertContains(sql, plan, parentOp);
                    } else {
                        Assert.assertEquals(plan, 1, countPlanLines(plan, parentOp, 1));
                    }
                    Assert.assertEquals(plan, 1, countPlanLines(plan, "Hash Join", 1));
                    TestUtils.assertContains(sql, plan, demandNote);

                    // Insert an undrained WAL row before BATCH so evaluating v = 4_000 would suspend.
                    execute("INSERT INTO waiting VALUES (0)");
                    TestLatchedCounterFunctionFactory.reset(null);
                    final StringSink actual = new StringSink();
                    Assert.assertEquals(sql, 0, pollWalWaits(compiler, context, sql, actual));
                    final int batchCount = TestLatchedCounterFunctionFactory.getCount();
                    Assert.assertTrue(sql + " evaluated too many rows [max=" + maxEval + ", batch=" + batchCount + ']',
                            batchCount > 0 && batchCount <= maxEval);
                    TestUtils.assertEquals(sql, testCase[3], actual);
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
            final String[] keys = {"k", "many", "small_key", "late_collision"};
            for (int ki = 0; ki < keys.length; ki++) {
                final String key = keys[ki];
                for (int fi = 0; fi < 2; fi++) {
                    final String filter = fi == 0 ? "" : " WHERE id % 5 != 1";
                    final String sql = "SELECT id, avg(v) OVER (PARTITION BY " + key + ") FROM cached_int_groups" + filter;
                    TestUtils.assertContains(sql, explainBatch(compiler, context, sql), "Cached Window");
                    assertParallelBatchOrdered(compiler, context, sql, cachedIntGroupsWindowExpected(ki, 1, 32_793, fi == 1));
                }
            }
            assertParallelBatchOrdered(compiler, context,
                    "SELECT id, avg(v) OVER (PARTITION BY k) FROM cached_int_groups WHERE id < 17",
                    cachedIntGroupsWindowExpected(0, 1, 16, false));
            final String bound = "SELECT id, avg(v) OVER (PARTITION BY small_key) FROM cached_int_groups WHERE id >= :lo";
            context.getBindVariableService().setLong("lo", 1);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory batch = compiler.compile(bound, context).getRecordCursorFactory()) {
                for (long lo : new long[]{1, 8195, 32790, 7}) {
                    context.getBindVariableService().setLong("lo", lo);
                    TestUtils.assertEquals(bound, cachedIntGroupsWindowExpected(2, (int) lo, 32_793, false), printFactoryRows(batch, context));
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
            final TreeMap<String, long[]> groups = new TreeMap<>();
            for (int x = 1; x <= 1_280; x++) {
                final int rem = (x - 1) % 40;
                final int id = rem < 30 ? rem : 100 + ((x - 1) / 40) * 10 + rem - 30;
                final String c4 = rpad("k" + id, (id * 397) % 3_000 + 1, 'p');
                final long[] st = groups.get(c4);
                if (st == null) {
                    groups.put(c4, new long[]{x, 1L});
                } else {
                    st[1]++;
                }
            }
            final StringBuilder expected = new StringBuilder("c4\tk\tm\tc\n");
            for (Map.Entry<String, long[]> e : groups.entrySet()) {
                expected.append(e.getKey()).append("\t0\t").append(formatDouble(e.getValue()[0])).append('\t').append(e.getValue()[1]).append('\n');
            }
            assertParallelBatchOrdered(compiler, context, "SELECT c4, k, min(c0) m, count() c FROM t ORDER BY c4, k", expected);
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
            final String[] days = {"2024-01-01", "2024-01-02", "2024-01-03"};
            for (int di = 0; di < days.length; di++) {
                final String day = days[di];
                final int xLo = di == 2 ? 8_641 : 1;
                final int xHi = di == 2 ? 17_280 : 8_640;
                final boolean day0 = di == 0;
                final String[] orders = {"k, ts desc", "k desc, ts"};
                for (int oi = 0; oi < orders.length; oi++) {
                    final String order = orders[oi];
                    final String[] kSeq = oi == 0 ? new String[]{"A", "B"} : new String[]{"B", "A"};
                    final StringBuilder expVkn = new StringBuilder("v\tk\tnote\n");
                    final StringBuilder expVk = new StringBuilder("v\tk\n");
                    final List<String> mod7Rows = new ArrayList<>();
                    for (String targetK : kSeq) {
                        final int start = oi == 0 ? xHi : xLo;
                        final int end = oi == 0 ? xLo - 1 : xHi + 1;
                        final int step = oi == 0 ? -1 : 1;
                        for (int x = start; x != end; x += step) {
                            final int rem = x % 5;
                            final String rowK = day0
                                    ? (rem == 0 ? "A" : rem == 1 ? "B" : "C")
                                    : (rem == 0 ? "B" : rem == 1 ? "A" : "C");
                            if (!targetK.equals(rowK)) {
                                continue;
                            }
                            final String note = day0 ? "" : ("value-" + x);
                            expVkn.append(x).append('\t').append(rowK).append('\t').append(note).append('\n');
                            expVk.append(x).append('\t').append(rowK).append('\n');
                            if (x % 7 == 2) {
                                mod7Rows.add(x + "\t" + note + "\n");
                            }
                        }
                    }
                    final StringBuilder expTail = new StringBuilder("v\tnote\n");
                    for (int i = Math.max(0, mod7Rows.size() - 5); i < mod7Rows.size(); i++) {
                        expTail.append(mod7Rows.get(i));
                    }
                    final String source = " from prices where k in ('B','A','B') and ts in '" + day + "'";
                    final String tail = " order by " + order;
                    assertParallelBatchOrdered(compiler, context, "select v, k, note" + source + tail, expVkn);
                    assertParallelBatchOrdered(compiler, context, "select v, k" + source + tail, expVk);
                    assertParallelBatchOrdered(compiler, context, "select v, note" + source + " and v%7=2" + tail + " limit -5", expTail);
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
                    final boolean isLong = "l".equals(key);
                    final String full = "SELECT " + key + ", sum(d), count(*), sum(n) FROM ordered_groups";
                    assertPlanLine(compiler, context, full, "Partial Group By", 4);
                    final String expectedFull = orderedNumericGroupsExpected(isLong, 1, false);
                    assertNumericGroups(full, expectedFull, printRows(compiler, context, full, QueryEngine.BATCH));
                    for (int wi = 0; wi < 2; wi++) {
                        final boolean filterMod7 = wi == 1;
                        final String where = filterMod7 ? " AND id%7<>2" : "";
                        final String sql = "SELECT " + key + ", sum(d), count(*), sum(n) FROM ordered_groups WHERE id>=:lo" + where;
                        context.getBindVariableService().setLong("lo", 1);
                        assertPlanLine(compiler, context, sql, "Partial Group By", 4);
                        final QueryEngine previousEngine = context.getQueryEngine();
                        context.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursorFactory grouped = compiler.compile(sql, context).getRecordCursorFactory()) {
                            for (long lo : new long[]{1, 24578, 131050, 132000, 1}) {
                                serial.getBindVariableService().setLong("lo", lo);
                                context.getBindVariableService().setLong("lo", lo);
                                final String expected = orderedNumericGroupsExpected(isLong, lo, filterMod7);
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
            final TableData a = TableData.read(engine, "a");
            final TableData c = TableData.read(engine, "c");
            final int aS = a.col("s"), cV = c.col("v");
            for (String join : new String[]{"RIGHT", "FULL"}) {
                final boolean isFull = "FULL".equals(join);
                final StringBuilder q1 = new StringBuilder("k\ts\ty\tv\tk1\tw\n");
                for (int dk = 1; dk <= 2_500; dk++) {
                    final int dw = dk % 50;
                    if (dk % 2 == 0) {
                        final int ak = dk / 2;
                        for (int ci = 0; ci < 3; ci++) {
                            q1.append(ak).append('\t').append(a.printed[ak - 1][aS]).append('\t')
                                    .append(ci + 1).append('\t').append(c.printed[ci][cV]).append('\t')
                                    .append(dk).append('\t').append(dw).append('\n');
                        }
                    } else {
                        q1.append("null\t\tnull\t\t").append(dk).append('\t').append(dw).append('\n');
                    }
                }
                if (isFull) {
                    for (int ak = 1_251; ak <= 3_000; ak++) {
                        for (int ci = 0; ci < 3; ci++) {
                            q1.append(ak).append('\t').append(a.printed[ak - 1][aS]).append('\t')
                                    .append(ci + 1).append('\t').append(c.printed[ci][cV]).append("\tnull\tnull\n");
                        }
                    }
                }
                assertBatchUnordered("SELECT a.k, a.s, c.y, c.v, d.k, d.w FROM a CROSS JOIN c " + join + " JOIN d ON a.x = d.k", q1.toString());
                final StringBuilder q2 = new StringBuilder("k\ty\tk1\n");
                final boolean[] aMatched = new boolean[60];
                for (int dk = 1; dk < 40; dk++) {
                    final int dw = dk % 50;
                    boolean dMatched = false;
                    for (int ak = 1; ak < 60; ak++) {
                        if (ak < dw) {
                            dMatched = true;
                            aMatched[ak] = true;
                            for (int cy = 1; cy <= 3; cy++) {
                                q2.append(ak).append('\t').append(cy).append('\t').append(dk).append('\n');
                            }
                        }
                    }
                    if (!dMatched) {
                        q2.append("null\tnull\t").append(dk).append('\n');
                    }
                }
                if (isFull) {
                    for (int ak = 1; ak < 60; ak++) {
                        if (!aMatched[ak]) {
                            for (int cy = 1; cy <= 3; cy++) {
                                q2.append(ak).append('\t').append(cy).append("\tnull\n");
                            }
                        }
                    }
                }
                assertBatchUnordered("SELECT a.k, c.y, d.k FROM (SELECT * FROM a WHERE k < 60) a CROSS JOIN c " + join
                        + " JOIN (SELECT * FROM d WHERE k < 40) d ON a.k < d.w", q2.toString());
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
            final int[][] aRows = {{1, 1, 0}, {2, 2, 1}, {3, 3, -1}, {Numbers.INT_NULL, 4, 0}, {2, 5, 1}};
            final String[] aSyms = {"p", "q"};
            final Object[][] cRows = {{10, "ten"}, {20, null}, {Numbers.INT_NULL, "n"}};
            final Object[][] oRows = {{7, "seven"}};
            final Object[][] eRows = {};
            final int[][] dRows = {{2, 1}, {5, 2}, {Numbers.INT_NULL, 3}, {2, 4}, {9, 5}};
            final Object[][][] crosses = {cRows, oRows, eRows};
            final String[] crossNames = {"c", "o", "e"};
            for (String join : new String[]{"RIGHT", "FULL"}) {
                final boolean isFull = "FULL".equals(join);
                for (int ci = 0; ci < crossNames.length; ci++) {
                    final String cross = crossNames[ci];
                    final Object[][] cr = crosses[ci];
                    final String from = " FROM a CROSS JOIN " + cross + " c " + join + " JOIN d ON ";
                    final List<Object[]> ac = new ArrayList<>();
                    for (int[] a : aRows) {
                        for (Object[] c : cr) {
                            ac.add(new Object[]{a[0], a[1], a[2] < 0 ? null : aSyms[a[2]], c[0], c[1]});
                        }
                    }
                    // 1. a.x = d.k (plus derived WHERE / aggregate queries)
                    final StringBuilder q1 = new StringBuilder("k\tx\ts\ty\tv\tdk\tw\n");
                    final StringBuilder q4 = new StringBuilder("k\ty\tv\tw\n");
                    final StringBuilder q5 = new StringBuilder("k\ty\tw\n");
                    long n6 = 0, sy6 = 0, sw6 = 0, ns6 = 0;
                    boolean hasSy6 = false, hasSw6 = false;
                    final boolean[] acMatched1 = new boolean[ac.size()];
                    for (int[] d : dRows) {
                        boolean dMatched = false;
                        for (int i = 0; i < ac.size(); i++) {
                            final Object[] l = ac.get(i);
                            if ((int) l[1] == d[0]) {
                                dMatched = true;
                                acMatched1[i] = true;
                                final int ak = (int) l[0];
                                final String as = (String) l[2];
                                final int cy = (int) l[3];
                                final String cv = (String) l[4];
                                q1.append(ak == Numbers.INT_NULL ? "null" : ak).append('\t').append(l[1]).append('\t')
                                        .append(as == null ? "" : as).append('\t').append(cy == Numbers.INT_NULL ? "null" : cy).append('\t')
                                        .append(cv == null ? "" : cv).append('\t').append(d[0] == Numbers.INT_NULL ? "null" : d[0]).append('\t').append(d[1]).append('\n');
                                if ((cy != Numbers.INT_NULL && cy > 10) || cv == null) {
                                    q4.append(ak == Numbers.INT_NULL ? "null" : ak).append('\t').append(cy == Numbers.INT_NULL ? "null" : cy).append('\t')
                                            .append(cv == null ? "" : cv).append('\t').append(d[1]).append('\n');
                                }
                                if ((ak == Numbers.INT_NULL ? 0 : ak) + d[1] > 3) {
                                    q5.append(ak == Numbers.INT_NULL ? "null" : ak).append('\t').append(cy == Numbers.INT_NULL ? "null" : cy).append('\t').append(d[1]).append('\n');
                                }
                                n6++;
                                if (cy != Numbers.INT_NULL) {
                                    sy6 += cy;
                                    hasSy6 = true;
                                }
                                sw6 += d[1];
                                hasSw6 = true;
                                if (as != null) {
                                    ns6++;
                                }
                            }
                        }
                        if (!dMatched) {
                            q1.append("null\tnull\t\tnull\t\t").append(d[0] == Numbers.INT_NULL ? "null" : d[0]).append('\t').append(d[1]).append('\n');
                            q4.append("null\tnull\t\t").append(d[1]).append('\n');
                            if (d[1] > 3) {
                                q5.append("null\tnull\t").append(d[1]).append('\n');
                            }
                            n6++;
                            sw6 += d[1];
                            hasSw6 = true;
                        }
                    }
                    if (isFull) {
                        for (int i = 0; i < ac.size(); i++) {
                            if (!acMatched1[i]) {
                                final Object[] l = ac.get(i);
                                final int ak = (int) l[0];
                                final String as = (String) l[2];
                                final int cy = (int) l[3];
                                final String cv = (String) l[4];
                                q1.append(ak == Numbers.INT_NULL ? "null" : ak).append('\t').append(l[1]).append('\t')
                                        .append(as == null ? "" : as).append('\t').append(cy == Numbers.INT_NULL ? "null" : cy).append('\t')
                                        .append(cv == null ? "" : cv).append("\tnull\tnull\n");
                                if ((cy != Numbers.INT_NULL && cy > 10) || cv == null) {
                                    q4.append(ak == Numbers.INT_NULL ? "null" : ak).append('\t').append(cy == Numbers.INT_NULL ? "null" : cy).append('\t')
                                            .append(cv == null ? "" : cv).append("\tnull\n");
                                }
                                n6++;
                                if (cy != Numbers.INT_NULL) {
                                    sy6 += cy;
                                    hasSy6 = true;
                                }
                                if (as != null) {
                                    ns6++;
                                }
                            }
                        }
                    }
                    final String q6 = "n\tsy\tsw\tns\n" + n6 + "\t" + (hasSy6 ? Long.toString(sy6) : "null") + "\t"
                            + (hasSw6 ? Long.toString(sw6) : "null") + "\t" + ns6 + "\n";
                    // 2. a.x < d.w
                    final StringBuilder q2 = new StringBuilder("k\ty\tw\n");
                    final boolean[] acMatched2 = new boolean[ac.size()];
                    for (int[] d : dRows) {
                        boolean dMatched = false;
                        for (int i = 0; i < ac.size(); i++) {
                            final Object[] l = ac.get(i);
                            if ((int) l[1] < d[1]) {
                                dMatched = true;
                                acMatched2[i] = true;
                                final int ak = (int) l[0];
                                final int cy = (int) l[3];
                                q2.append(ak == Numbers.INT_NULL ? "null" : ak).append('\t').append(cy == Numbers.INT_NULL ? "null" : cy).append('\t').append(d[1]).append('\n');
                            }
                        }
                        if (!dMatched) {
                            q2.append("null\tnull\t").append(d[1]).append('\n');
                        }
                    }
                    if (isFull) {
                        for (int i = 0; i < ac.size(); i++) {
                            if (!acMatched2[i]) {
                                final Object[] l = ac.get(i);
                                final int ak = (int) l[0];
                                final int cy = (int) l[3];
                                q2.append(ak == Numbers.INT_NULL ? "null" : ak).append('\t').append(cy == Numbers.INT_NULL ? "null" : cy).append("\tnull\n");
                            }
                        }
                    }
                    // 3. a.x = d.k AND a.s = 'q'
                    final StringBuilder q3 = new StringBuilder("k\ts\ty\tw\n");
                    final boolean[] acMatched3 = new boolean[ac.size()];
                    for (int[] d : dRows) {
                        boolean dMatched = false;
                        for (int i = 0; i < ac.size(); i++) {
                            final Object[] l = ac.get(i);
                            if ((int) l[1] == d[0] && "q".equals(l[2])) {
                                dMatched = true;
                                acMatched3[i] = true;
                                final int ak = (int) l[0];
                                final int cy = (int) l[3];
                                q3.append(ak == Numbers.INT_NULL ? "null" : ak).append("\tq\t").append(cy == Numbers.INT_NULL ? "null" : cy).append('\t').append(d[1]).append('\n');
                            }
                        }
                        if (!dMatched) {
                            q3.append("null\t\tnull\t").append(d[1]).append('\n');
                        }
                    }
                    if (isFull) {
                        for (int i = 0; i < ac.size(); i++) {
                            if (!acMatched3[i]) {
                                final Object[] l = ac.get(i);
                                final int ak = (int) l[0];
                                final String as = (String) l[2];
                                final int cy = (int) l[3];
                                q3.append(ak == Numbers.INT_NULL ? "null" : ak).append('\t').append(as == null ? "" : as).append('\t')
                                        .append(cy == Numbers.INT_NULL ? "null" : cy).append("\tnull\n");
                            }
                        }
                    }
                    assertBatchUnordered("SELECT a.k, a.x, a.s, c.y, c.v, d.k dk, d.w" + from + "a.x = d.k", q1.toString());
                    assertBatchUnordered("SELECT a.k, c.y, d.w" + from + "a.x < d.w", q2.toString());
                    assertBatchUnordered("SELECT a.k, a.s, c.y, d.w" + from + "a.x = d.k AND a.s = 'q'", q3.toString());
                    assertBatchUnordered("SELECT a.k, c.y, c.v, d.w" + from + "a.x = d.k WHERE c.y > 10 OR c.v IS NULL", q4.toString());
                    assertBatchUnordered("SELECT a.k, c.y, d.w" + from + "a.x = d.k WHERE coalesce(a.k, 0) + d.w > 3", q5.toString());
                    assertBatchUnordered("SELECT count() n, sum(c.y) sy, sum(d.w) sw, count(a.s) ns" + from + "a.x = d.k", q6);
                }
            }
            // a CROSS JOIN c RIGHT JOIN d ON a.x = d.k JOIN o ON o.y > d.w
            final StringBuilder qRightO = new StringBuilder("k\ty\tw\tv\n");
            final List<int[]> acFullD = new ArrayList<>();
            final List<int[]> acPairs = new ArrayList<>();
            for (int[] a : aRows) {
                for (Object[] c : cRows) {
                    acPairs.add(new int[]{a[0], a[1], (int) c[0]});
                }
            }
            final boolean[] acMatchedFull = new boolean[acPairs.size()];
            for (int[] d : dRows) {
                boolean dMatched = false;
                for (int i = 0; i < acPairs.size(); i++) {
                    final int[] l = acPairs.get(i);
                    if (l[1] == d[0]) {
                        dMatched = true;
                        acMatchedFull[i] = true;
                        qRightO.append(l[0] == Numbers.INT_NULL ? "null" : l[0]).append('\t')
                                .append(l[2] == Numbers.INT_NULL ? "null" : l[2]).append('\t').append(d[1]).append("\tseven\n");
                        acFullD.add(new int[]{l[0], l[2], d[1]});
                    }
                }
                if (!dMatched) {
                    qRightO.append("null\tnull\t").append(d[1]).append("\tseven\n");
                    acFullD.add(new int[]{Numbers.INT_NULL, Numbers.INT_NULL, d[1]});
                }
            }
            for (int i = 0; i < acPairs.size(); i++) {
                if (!acMatchedFull[i]) {
                    final int[] l = acPairs.get(i);
                    acFullD.add(new int[]{l[0], l[2], Numbers.INT_NULL});
                }
            }
            assertBatchUnordered("SELECT a.k, c.y, d.w, o.v FROM a CROSS JOIN c RIGHT JOIN d ON a.x = d.k JOIN o ON o.y > d.w", qRightO.toString());
            final String[] secondNames = {"e", "o", "c"};
            final Object[][][] secondTables = {eRows, oRows, cRows};
            for (int si = 0; si < secondNames.length; si++) {
                final StringBuilder qChain = new StringBuilder("k\ty\tw\tv\tk1\n");
                final Object[][] bRows = secondTables[si];
                final boolean[] fMatched = new boolean[dRows.length];
                for (int[] l : acFullD) {
                    for (Object[] b : bRows) {
                        final String bv = b[1] == null ? "" : (String) b[1];
                        boolean lMatched = false;
                        for (int fi = 0; fi < dRows.length; fi++) {
                            if (l[2] == dRows[fi][0]) {
                                lMatched = true;
                                fMatched[fi] = true;
                                qChain.append(l[0] == Numbers.INT_NULL ? "null" : l[0]).append('\t')
                                        .append(l[1] == Numbers.INT_NULL ? "null" : l[1]).append('\t')
                                        .append(l[2] == Numbers.INT_NULL ? "null" : l[2]).append('\t')
                                        .append(bv).append('\t')
                                        .append(dRows[fi][0] == Numbers.INT_NULL ? "null" : dRows[fi][0]).append('\n');
                            }
                        }
                        if (!lMatched) {
                            qChain.append(l[0] == Numbers.INT_NULL ? "null" : l[0]).append('\t')
                                    .append(l[1] == Numbers.INT_NULL ? "null" : l[1]).append('\t')
                                    .append(l[2] == Numbers.INT_NULL ? "null" : l[2]).append('\t')
                                    .append(bv).append("\tnull\n");
                        }
                    }
                }
                for (int fi = 0; fi < dRows.length; fi++) {
                    if (!fMatched[fi]) {
                        qChain.append("null\tnull\tnull\t\t")
                                .append(dRows[fi][0] == Numbers.INT_NULL ? "null" : dRows[fi][0]).append('\n');
                    }
                }
                assertBatchUnordered("SELECT a.k, c.y, d.w, b.v, f.k FROM a CROSS JOIN c FULL JOIN d ON a.x = d.k "
                        + "CROSS JOIN " + secondNames[si] + " b FULL JOIN d f ON d.w = f.k", qChain.toString());
            }
        });
    }

    @Test
    public void testOuterCrossJoinParallel() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE a AS (SELECT x::int k, (x * 2)::int x, rnd_symbol('p', 'q', NULL) s FROM long_sequence(200_000))", context);
            engine.execute("CREATE TABLE c AS (SELECT x::int y FROM long_sequence(3))", context);
            engine.execute("CREATE TABLE d AS (SELECT x::int k, (x % 50)::int w FROM long_sequence(150_000))", context);
            final TableData aData = TableData.read(engine, "a");
            final int aS = aData.col("s");
            long rN = 0, rSk = 0, rSy = 0, rSw = 0, rNs = 0;
            for (int dk = 1; dk <= 150_000; dk++) {
                final int dw = dk % 50;
                if (dk % 2 == 0) {
                    final int ak = dk / 2;
                    rN += 3;
                    rSk += 3L * ak;
                    rSy += 6L;
                    rSw += 3L * dw;
                    if (!aData.isNull[ak - 1][aS]) {
                        rNs += 3;
                    }
                } else {
                    rN += 1;
                    rSw += dw;
                }
            }
            long fN = 0, fSk = 0, fSy = 0, fSw = 0;
            for (int ak = 1; ak <= 200_000; ak++) {
                if (ak <= 75_000) {
                    if (ak % 3 == 0) {
                        fN += 3;
                        fSk += 3L * ak;
                        fSy += 6L;
                        fSw += 3L * ((2 * ak) % 50);
                    }
                } else {
                    fN += 3;
                    fSk += 3L * ak;
                    fSy += 6L;
                }
            }
            assertParallelBatchOrdered(compiler, context,
                    "SELECT count() n, sum(a.k) sk, sum(c.y) sy, sum(d.w) sw, count(a.s) ns FROM a CROSS JOIN c RIGHT JOIN d ON a.x = d.k",
                    "n\tsk\tsy\tsw\tns\n" + rN + "\t" + rSk + "\t" + rSy + "\t" + rSw + "\t" + rNs + "\n");
            assertParallelBatchOrdered(compiler, context,
                    "SELECT count() n, sum(a.k) sk, sum(c.y) sy, sum(d.w) sw FROM a CROSS JOIN c FULL JOIN d ON a.x = d.k WHERE a.k % 3 = 0 OR d.k IS NULL",
                    "n\tsk\tsy\tsw\n" + fN + "\t" + fSk + "\t" + fSy + "\t" + fSw + "\n");
            assertParallelBatchOrdered(compiler, context,
                    "SELECT a.k, c.y, d.k FROM a CROSS JOIN c RIGHT JOIN d ON a.x = d.k ORDER BY d.k DESC, c.y LIMIT 7",
                    """
                            k\ty\tk1
                            75000\t1\t150000
                            75000\t2\t150000
                            75000\t3\t150000
                            null\tnull\t149999
                            74999\t1\t149998
                            74999\t2\t149998
                            74999\t3\t149998
                            """);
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
                assertParallelBatchUnordered(compiler, context, "select p.id, b.id" + from + " and b.id<>3 and b.v<=p.id",
                        "id\tid1\n5\t1\n5\t2\n5\t4\n5\t5\n7\tnull\n");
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
            final long[] sumV = new long[4];
            final long[] sumK = new long[4];
            for (int x = 1; x <= 2_000; x++) {
                final int ki = x % 5;
                if (ki >= 1 && ki <= 3) {
                    sumV[ki] += x;
                    sumK[ki] += x % 7;
                }
            }
            final String expected = "ki\tcount_distinct\tsum\tsum1\n"
                    + "1\t400\t" + sumV[1] + "\t" + sumK[1] + "\n"
                    + "2\t400\t" + sumV[2] + "\t" + sumK[2] + "\n"
                    + "3\t400\t" + sumV[3] + "\t" + sumK[3] + "\n";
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
                        TestUtils.assertEquals(sql, sortedRows(expected), sortedRows(actual));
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
            final TableData li = TableData.read(engine, "li");
            final boolean[] okFlagGt1 = new boolean[300];
            final boolean[] okFlagGt3PkLt100 = new boolean[300];
            final boolean[] okFlagEq0 = new boolean[300];
            BigDecimal sumV = BigDecimal.ZERO;
            boolean hasV = false;
            long leftM = 0, leftC = 0;
            for (int r = 0; r < li.rowCount; r++) {
                final int pk = li.getInt(r, 0);
                final int ok = li.getInt(r, 1);
                final BigDecimal price = li.getDecimal(r, 2);
                final int flag = li.getInt(r, 3);
                if (flag > 1) {
                    okFlagGt1[ok] = true;
                }
                if (flag > 3 && pk < 100) {
                    okFlagGt3PkLt100[ok] = true;
                }
                if (flag == 0) {
                    okFlagEq0[ok] = true;
                }
                if (flag > 0) {
                    leftC++;
                    if (pk >= 1 && pk <= 500) {
                        leftM++;
                    }
                    if (price != null) {
                        sumV = sumV.add(price.multiply(BigDecimal.valueOf(2)));
                        hasV = true;
                    }
                }
            }
            final long[] f0Cnt = new long[4];
            final long[] f1Cnt = new long[4];
            final long[] f3Cnt = new long[4];
            long prunedCnt = 0;
            long rightC = 0, rightS = 0, rightM = 0;
            for (int ok = 1; ok <= 300; ok++) {
                final int prio = ok % 4;
                final int okIdx = ok < 300 ? ok : 0;
                final boolean hasGt1 = ok < 300 && okFlagGt1[okIdx];
                final boolean hasGt3 = ok < 300 && okFlagGt3PkLt100[okIdx];
                final boolean hasEq0 = ok < 300 && okFlagEq0[okIdx];
                if (ok > 10 && hasGt1) {
                    f0Cnt[prio]++;
                }
                if (ok > 10 && !hasGt3) {
                    f1Cnt[prio]++;
                }
                if (hasEq0) {
                    f3Cnt[prio]++;
                }
                if (ok > 200 && hasGt1) {
                    prunedCnt++;
                }
                if (prio > 0) {
                    final int rem = ok % 7;
                    if (rem <= 1) {
                        rightC++;
                        rightS += prio;
                    } else {
                        rightC += rem - 1;
                        rightS += (long) (rem - 1) * prio;
                        rightM += rem - 1;
                    }
                }
            }
            final StringBuilder exp0 = new StringBuilder("prio\tc\n");
            final StringBuilder exp1 = new StringBuilder("prio\tc\n");
            final StringBuilder exp3 = new StringBuilder("p2\tc\n");
            for (int p = 0; p < 4; p++) {
                if (f0Cnt[p] > 0) {
                    exp0.append(p).append('\t').append(f0Cnt[p]).append('\n');
                }
                if (f1Cnt[p] > 0) {
                    exp1.append(p).append('\t').append(f1Cnt[p]).append('\n');
                }
                if (f3Cnt[p] > 0) {
                    exp3.append(p + 1).append('\t').append(f3Cnt[p]).append('\n');
                }
            }
            final String exp2 = "v\tm\tc\n" + (hasV ? sumV.setScale(2).toPlainString() : "") + "\t" + leftM + "\t" + leftC + "\n";
            final String[][] fused = {
                    {
                            "SELECT o.prio, count() c FROM read_parquet('od.parquet') o WHERE o.ok > 10"
                                    + " AND EXISTS (SELECT * FROM read_parquet('li.parquet') l WHERE l.ok = o.ok AND l.flag > 1) ORDER BY 1",
                            exp0.toString()
                    },
                    {
                            "SELECT o.prio, count() c FROM read_parquet('od.parquet') o WHERE o.ok > 10"
                                    + " AND NOT EXISTS (SELECT * FROM read_parquet('li.parquet') l WHERE l.ok = o.ok AND l.flag > 3 AND l.pk < 100) ORDER BY 1",
                            exp1.toString()
                    },
                    {
                            "SELECT sum(l.v) v, count(p.pk) m, count() c FROM (SELECT pk, price * 2 v FROM read_parquet('li.parquet') WHERE flag > 0) l"
                                    + " LEFT JOIN read_parquet('pa.parquet') p ON l.pk = p.pk",
                            exp2
                    },
                    {
                            "SELECT o.p2, count() c FROM (SELECT ok, prio + 1 p2 FROM od) o WHERE EXISTS (SELECT * FROM li WHERE li.ok = o.ok AND li.flag = 0) ORDER BY 1",
                            exp3.toString()
                    }
            };
            for (String[] query : fused) {
                final String sql = query[0];
                assertParallelBatchOrdered(compiler, context, sql, query[1]);
                final String plan = explainBatch(compiler, context, sql);
                Assert.assertEquals(sql, 1, countPlanLines(plan, "Partial Group By", 4));
                TestUtils.assertContains(sql, plan, "merges partial groups");
                assertGathersSortedResultOnly(sql, plan);
            }
            // the filter of the outer input runs in the drivers of its scan, which probe the build of the sub-query's keys
            final String semi = fused[0][0];
            final String readMode = isExplicitRead()
                    ? (configuration.getBatchReadMode().isDirectIo() ? "direct_io" : "io")
                    : null;
            final String odExtra = readMode != null ? "\n       read: " + readMode + "\n       read after filter: prio" : "";
            final String liExtra = readMode != null ? "\n       read: " + readMode : "";
            final String expectedSemiPlan = """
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
                    """
                    .replace("dictionary filter: o.ok > 10", "dictionary filter: o.ok > 10" + odExtra)
                    .replace("dictionary filter: flag > 1 AND ok > 10", "dictionary filter: flag > 1 AND ok > 10" + liExtra);
            TestUtils.assertEquals(semi, expectedSemiPlan, explainBatch(compiler, context, semi));
            // the scan that drives the probes skips the row groups whose statistics prove the filter over it keeps none of
            // their rows, 1 to 192 of the 64-row groups of od.parquet, and the build's scan skips none
            final String pruned = "SELECT count() c FROM read_parquet('od.parquet') o WHERE o.ok > 200"
                    + " AND EXISTS (SELECT * FROM read_parquet('li.parquet') l WHERE l.ok = o.ok AND l.flag > 1)";
            assertParallelBatchOrdered(compiler, context, pruned, "c\n" + prunedCnt + "\n");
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
            assertParallelBatchOrdered(compiler, context, right, "c\ts\tm\n" + rightC + "\t" + rightS + "\t" + rightM + "\n");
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
            final TableData li = TableData.read(engine, "li");
            // type index: 0 = null, 1 = "PROMO BRUSHED", 2 = "STANDARD" (already in ORDER BY p.type order)
            final String[] typeNames = {"", "PROMO BRUSHED", "STANDARD"};
            BigDecimal gRev = BigDecimal.ZERO, gPromo = BigDecimal.ZERO;
            boolean gHasRev = false, gHasPromo = false;
            long gCnt = 0;
            final BigDecimal[][] ptRev = new BigDecimal[4][3];
            final long[][] ptCnt = new long[4][3];
            final long[] tCnt = new long[3];
            final BigDecimal[] tMaxP = new BigDecimal[3];
            final BigDecimal[] tSumP = new BigDecimal[3];
            final long[] tSumF = new long[3];
            for (int r = 0; r < li.rowCount; r++) {
                final int pk = li.getInt(r, 0);
                if (pk < 1 || pk > 500) {
                    continue;
                }
                final int ok = li.getInt(r, 1);
                final BigDecimal price = li.getDecimal(r, 2);
                final BigDecimal disc = li.getDecimal(r, 3);
                final int flag = li.getInt(r, 4);
                final int ti = pk % 3 == 0 ? 1 : pk % 3 == 1 ? 2 : 0;
                final BigDecimal rev = price != null && disc != null ? price.multiply(BigDecimal.ONE.subtract(disc)) : null;
                gCnt++;
                if (rev != null) {
                    gRev = gRev.add(rev);
                    gHasRev = true;
                }
                if (ti == 1) {
                    if (rev != null) {
                        gPromo = gPromo.add(rev);
                        gHasPromo = true;
                    }
                } else {
                    gHasPromo = true;
                }
                tCnt[ti]++;
                tSumF[ti] += flag;
                if (price != null) {
                    if (tMaxP[ti] == null || price.compareTo(tMaxP[ti]) > 0) {
                        tMaxP[ti] = price;
                    }
                    tSumP[ti] = tSumP[ti] == null ? price : tSumP[ti].add(price);
                }
                if (flag > 0 && ok >= 1 && ok <= 300) {
                    final int prio = ok % 4;
                    ptCnt[prio][ti]++;
                    if (rev != null) {
                        ptRev[prio][ti] = ptRev[prio][ti] == null ? rev : ptRev[prio][ti].add(rev);
                    }
                }
            }
            final String exp0 = "revenue\tpromo\tcount\n" + (gHasRev ? gRev.setScale(4).toPlainString() : "") + "\t"
                    + (gHasPromo ? gPromo.setScale(4).toPlainString() : "") + "\t" + gCnt + "\n";
            final StringBuilder exp1 = new StringBuilder("prio\ttype\trevenue\tcount\n");
            for (int prio = 0; prio < 4; prio++) {
                for (int ti = 0; ti < 3; ti++) {
                    if (ptCnt[prio][ti] > 0) {
                        exp1.append(prio).append('\t').append(typeNames[ti]).append('\t')
                                .append(ptRev[prio][ti] != null ? ptRev[prio][ti].setScale(4).toPlainString() : "").append('\t')
                                .append(ptCnt[prio][ti]).append('\n');
                    }
                }
            }
            final StringBuilder exp2 = new StringBuilder("type\tcount\tmax\n");
            final StringBuilder expLayout = new StringBuilder("type\tcount\tsum\tsum1\n");
            for (int ti = 0; ti < 3; ti++) {
                if (tCnt[ti] > 0) {
                    exp2.append(typeNames[ti]).append('\t').append(tCnt[ti]).append('\t')
                            .append(tMaxP[ti] != null ? tMaxP[ti].setScale(2).toPlainString() : "").append('\n');
                    expLayout.append(typeNames[ti]).append('\t').append(tCnt[ti]).append('\t')
                            .append(tSumP[ti] != null ? tSumP[ti].setScale(2).toPlainString() : "").append('\t')
                            .append(tSumF[ti]).append('\n');
                }
            }
            final String join = " FROM read_parquet('li.parquet') l JOIN read_parquet('pa.parquet') p ON l.pk = p.pk";
            final String twoJoins = " FROM read_parquet('li.parquet') l JOIN read_parquet('pa.parquet') p ON l.pk = p.pk "
                    + "JOIN read_parquet('od.parquet') o ON l.ok = o.ok WHERE l.flag > 0";
            final String[][] queries = {
                    {"SELECT sum(l.price * (1 - l.disc)) revenue, sum(CASE WHEN p.type LIKE 'PROMO%' THEN l.price * (1 - l.disc) ELSE 0 END) promo, count()" + join, exp0},
                    {"SELECT o.prio, p.type, sum(l.price * (1 - l.disc)) revenue, count()" + twoJoins + " ORDER BY o.prio, p.type", exp1.toString()},
                    {"SELECT p.type, count(), max(l.price)" + join + " ORDER BY 1", exp2.toString()}
            };
            for (String[] q : queries) {
                final String sql = q[0];
                assertParallelBatchOrdered(compiler, context, sql, q[1]);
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
            TestUtils.assertEquals(layout, sortedRows(expLayout),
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
            final TableData li = TableData.read(engine, "li");
            final BigDecimal[] minPrice = new BigDecimal[700];
            final BigDecimal[] sumPrice = new BigDecimal[700];
            final int[] cntPrice = new int[700];
            @SuppressWarnings("unchecked") final List<Double>[] dvByPk = new List[700];
            final boolean[] okKeysMatch = new boolean[300];
            final boolean[] okCondMatch = new boolean[300];
            for (int r = 0; r < li.rowCount; r++) {
                final int pk = li.getInt(r, 1);
                final int ok = li.getInt(r, 2);
                final BigDecimal price = li.getDecimal(r, 3);
                final double dv = li.getDouble(r, 4);
                final int flag = li.getInt(r, 5);
                if (dvByPk[pk] == null) {
                    dvByPk[pk] = new ArrayList<>();
                }
                dvByPk[pk].add(dv);
                if (price != null) {
                    if (minPrice[pk] == null || price.compareTo(minPrice[pk]) < 0) {
                        minPrice[pk] = price;
                    }
                    sumPrice[pk] = sumPrice[pk] == null ? price : sumPrice[pk].add(price);
                    cntPrice[pk]++;
                }
                if (pk >= 1 && pk <= 500) {
                    if (flag > 1) {
                        okKeysMatch[ok] = true;
                    }
                    if (ok >= 1 && price != null && price.compareTo(BigDecimal.valueOf(ok % 4)) > 0) {
                        okCondMatch[ok] = true;
                    }
                }
            }
            final String comparedExpected = """
                    id\te\tl\tg
                    1\tfalse\tfalse\ttrue
                    2\tfalse\ttrue\tfalse
                    3\ttrue\tfalse\tfalse
                    """;
            final String compared = "SELECT id, big = small e, big < small l, small < big g FROM dc ORDER BY id";
            assertParallelBatchOrdered(compiler, context, compared, comparedExpected);
            final StringBuilder g0 = new StringBuilder("pk\td\tm\ta\ts\te\tg\n");
            final StringBuilder g1 = new StringBuilder("pk\td\tm\n");
            final StringBuilder g2 = new StringBuilder("pk\tq\n");
            for (int pk = 0; pk < 700; pk++) {
                final boolean inPa = pk >= 1 && pk <= 500;
                final String dStr = inPa ? Integer.toString(pk) : "";
                final String mStr = minPrice[pk] != null ? minPrice[pk].setScale(2).toPlainString() : "";
                final String aStr = cntPrice[pk] > 0
                        ? sumPrice[pk].divide(BigDecimal.valueOf(cntPrice[pk]), 2, RoundingMode.HALF_EVEN).toPlainString() : "";
                final String sStr = sumPrice[pk] != null ? sumPrice[pk].setScale(2).toPlainString() : "";
                final boolean eVal = inPa && pk % 2 == 0;
                final boolean gVal = inPa && minPrice[pk] != null && minPrice[pk].compareTo(BigDecimal.valueOf(pk)) > 0;
                g0.append(pk).append('\t').append(dStr).append('\t').append(mStr).append('\t').append(aStr).append('\t')
                        .append(sStr).append('\t').append(eVal).append('\t').append(gVal).append('\n');
                g1.append(pk).append('\t').append(dStr).append('\t').append(mStr).append('\n');
                final List<Double> dvs = dvByPk[pk];
                Collections.sort(dvs);
                g2.append(pk).append('\t').append(formatDouble(dvs.get((dvs.size() - 1) / 2))).append('\n');
            }
            final StringBuilder g3 = new StringBuilder("pk\tid\n");
            for (int pk = 1; pk <= 500; pk++) {
                g3.append(pk).append("\t1\n").append(pk).append("\t2\n");
            }
            final String groups = " FROM (SELECT pk, min(price) m, avg(price) a, sum(price::DECIMAL(76, 2)) s, percentile_disc(dv, 0.5) q"
                    + " FROM read_parquet('li.parquet') GROUP BY pk) x LEFT JOIN read_parquet('pa.parquet') p ON p.pk = x.pk";
            // a cast of an INT to a DECIMAL(3, 0) can fail, and so can the end of a group of a percentile
            final String[][] groupQueries = {
                    {"SELECT x.pk, p.pk::DECIMAL(19, 0) d, x.m, x.a, x.s, p.s = 'a' e, x.m > p.pk::DECIMAL(19, 0) g" + groups + " ORDER BY 1", g0.toString()},
                    {"SELECT x.pk, p.pk::DECIMAL(3, 0) d, x.m" + groups + " ORDER BY 1", g1.toString()},
                    {"SELECT x.pk, x.q" + groups + " ORDER BY 1", g2.toString()},
                    {"SELECT x.pk, l.id FROM (SELECT pk, count() c FROM read_parquet('pa.parquet') GROUP BY pk) x"
                            + " CROSS JOIN read_parquet('li.parquet') l WHERE l.id < 3 ORDER BY 1, 2", g3.toString()}
            };
            for (String[] q : groupQueries) {
                final String sql = q[0];
                assertParallelBatchOrdered(compiler, context, sql, q[1]);
                final String plan = explainBatch(compiler, context, sql);
                Assert.assertEquals(sql, 1, countPlanLines(plan, "Partial Sort", 4));
                assertGathersSortedResultOnly(sql, plan);
            }
            // the drivers of the scan evaluate the filter under the join, which fails for every ok from 100 to 299, and sort
            // the joined rows, so the query raises the error of the driver that fails first. The GROUP BY of an expression,
            // which equals its column, aggregates every row, see SemiJoinReduction
            final String driverFailure = "SELECT l.id, x.c FROM (SELECT id, pk FROM read_parquet('li.parquet') WHERE ok::DECIMAL(2, 0) >= 0) l"
                    + " JOIN (SELECT pk % 1_000 k, count() c FROM read_parquet('pa.parquet') GROUP BY k) x ON x.k = l.pk ORDER BY 1";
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
            final long[] keysCnt = new long[4];
            final long[] condCnt = new long[4];
            for (int ok = 1; ok < 300; ok++) {
                if (okKeysMatch[ok]) {
                    keysCnt[ok % 4]++;
                }
                if (okCondMatch[ok]) {
                    condCnt[ok % 4]++;
                }
            }
            final StringBuilder expKeys = new StringBuilder("prio\tc\n");
            final StringBuilder expCond = new StringBuilder("prio\tc\n");
            for (int p = 0; p < 4; p++) {
                if (keysCnt[p] > 0) {
                    expKeys.append(p).append('\t').append(keysCnt[p]).append('\n');
                }
                if (condCnt[p] > 0) {
                    expCond.append(p).append('\t').append(condCnt[p]).append('\n');
                }
            }
            final String keys = "SELECT o.prio, count() c FROM read_parquet('od.parquet') o WHERE o.ok IN (SELECT l.ok FROM read_parquet('li.parquet') l"
                    + " JOIN read_parquet('pa.parquet') p ON l.pk = p.pk WHERE l.flag > 1) ORDER BY 1";
            assertParallelBatchOrdered(compiler, context, keys, expKeys);
            final String keysPlan = explainBatch(compiler, context, keys);
            TestUtils.assertContains(keys, keysPlan, "keeps the keys of its rows");
            TestUtils.assertNotContains(keys, keysPlan, "to Hash Build");
            final String condition = "SELECT o.prio, count() c FROM read_parquet('od.parquet') o WHERE EXISTS (SELECT * FROM read_parquet('li.parquet') l"
                    + " JOIN read_parquet('pa.parquet') p ON l.pk = p.pk WHERE l.ok = o.ok AND l.price > o.prio::DECIMAL(2, 0)) ORDER BY 1";
            assertParallelBatchOrdered(compiler, context, condition, expCond);
            final String conditionPlan = explainBatch(compiler, context, condition);
            TestUtils.assertContains(condition, conditionPlan, """
                    |   7 | S4  |           └─Hash Build          |              |       4 |
                    |   8 | S4  |             └─Projection        |              |       4 |
                    |*  9 | S4  |               └─Hash Join       |              |       4 |
                    """);
            TestUtils.assertNotContains(condition, conditionPlan, "to Hash Build");
            // each driver keeps the first rows of those it joins to the minima of the correlated sub-query, which reads the
            // input it shares with the outer query in any order
            final List<Object[]> corrRows = new ArrayList<>();
            for (int r = 0; r < li.rowCount; r++) {
                final int pk = li.getInt(r, 1);
                if (pk >= 1 && pk <= 500 && pk % 7 == 1) {
                    final BigDecimal price = li.getDecimal(r, 3);
                    if (Objects.equals(price, minPrice[pk])) {
                        corrRows.add(new Object[]{pk, li.getLong(r, 0), price});
                    }
                }
            }
            corrRows.sort((r1, r2) -> {
                final BigDecimal p1 = (BigDecimal) r1[2];
                final BigDecimal p2 = (BigDecimal) r2[2];
                final int cmp;
                if (p1 == null && p2 == null) {
                    cmp = 0;
                } else if (p1 == null) {
                    cmp = 1;
                } else if (p2 == null) {
                    cmp = -1;
                } else {
                    cmp = p2.compareTo(p1);
                }
                return cmp != 0 ? cmp : Long.compare((Long) r1[1], (Long) r2[1]);
            });
            final StringBuilder expCorr = new StringBuilder("pk\tid\tprice\n");
            for (int i = 0; i < Math.min(10, corrRows.size()); i++) {
                final Object[] row = corrRows.get(i);
                final BigDecimal p = (BigDecimal) row[2];
                expCorr.append(row[0]).append('\t').append(row[1]).append('\t')
                        .append(p == null ? "" : p.setScale(2).toPlainString()).append('\n');
            }
            final String correlated = "SELECT p.pk, l.id, l.price FROM read_parquet('pa.parquet') p JOIN read_parquet('li.parquet') l ON l.pk = p.pk"
                    + " WHERE p.pk % 7 = 1 AND l.price = (SELECT min(l2.price) FROM read_parquet('li.parquet') l2 WHERE l2.pk = p.pk)"
                    + " ORDER BY l.price DESC, l.id LIMIT 10";
            assertParallelBatchOrdered(compiler, context, correlated, expCorr);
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
            final String[] keys = {"k", "ip", "s"};
            for (int ki = 0; ki < keys.length; ki++) {
                final String key = keys[ki];
                final String sql = "SELECT " + key + ", count(*) FROM count_shards WHERE id >= :lo AND id%7 <> 0";
                context.getBindVariableService().setLong("lo", 1);
                assertPlanLine(compiler, context, sql, "Partial Group By", 4);
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory counts = compiler.compile(sql, context).getRecordCursorFactory()) {
                    for (long lo : new long[]{1, 32761, 49199, 50000, 1}) {
                        context.getBindVariableService().setLong("lo", lo);
                        final Map<String, Long> freq = new HashMap<>();
                        for (long x = Math.max(1L, lo); x <= 49_201L; x++) {
                            if (x % 7 == 0) {
                                continue;
                            }
                            final String keyStr = switch (ki) {
                                case 0 ->
                                        x % 43 == 0 ? "null" : x % 11 == 0 ? "0" : Integer.toString((int) ((x * 7_919L) % 4_093L - 2_046L));
                                case 1 -> x % 19 == 0 ? "" : formatIpv4((int) ((x % 257) + 1));
                                case 2 -> x % 17 == 0 ? "" : ("s" + (x % 251));
                                default -> throw new AssertionError();
                            };
                            freq.merge(keyStr, 1L, Long::sum);
                        }
                        final StringBuilder expected = new StringBuilder(key).append("\tcount\n");
                        for (Map.Entry<String, Long> e : freq.entrySet()) {
                            expected.append(e.getKey()).append('\t').append(e.getValue()).append('\n');
                        }
                        TestUtils.assertEquals(sql, sortedRows(expected), sortedRows(printFactoryRows(counts, context)));
                    }
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testScalarCursorCardinalityAcrossComparisonTypes() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table scalars as (select x::int i, x l, x::double d, x::timestamp ts from long_sequence(2))");
            final String error = "scalar sub-query returned more than one row";
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                for (String column : new String[]{"i", "l", "d", "ts", "null"}) {
                    final boolean isNull = column.equals("null");
                    final String select = "select " + (isNull ? "ts" : column) + " from scalars";
                    for (String op : isNull ? new String[]{"=", "!=", "<>"} : new String[]{"=", "!=", "<>", "<", "<=", ">", ">="}) {
                        final boolean expectedBool = switch (op) {
                            case "=" -> isNull;
                            case "!=", "<>" -> !isNull;
                            default -> false;
                        };
                        for (boolean swapped : new boolean[]{false, true}) {
                            final String prefix = "select " + (swapped ? "" : column + op);
                            final String suffix = (swapped ? op + column : "") + " from scalars";
                            final String emptySql = prefix + "(" + select + " where l=3)" + suffix;
                            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                            try (RecordCursorFactory factory = select(emptySql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                Assert.assertEquals(emptySql, 1, factory.getMetadata().getColumnCount());
                                Assert.assertEquals(emptySql, ColumnType.BOOLEAN, factory.getMetadata().getColumnType(0));
                                for (int pass = 0; pass < 2; pass++) {
                                    int rows = 0;
                                    while (cursor.hasNext()) {
                                        Assert.assertEquals(emptySql, expectedBool, cursor.getRecord().getBool(0));
                                        rows++;
                                    }
                                    Assert.assertEquals(emptySql, 2, rows);
                                    cursor.toTop();
                                }
                            }
                            assertBatchFails(prefix + "(" + select + ")" + suffix, error);
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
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
            BigDecimal avgPriceSum = BigDecimal.ZERO;
            int avgReads = 0;
            for (int x = 1; x <= 12_000; x++) {
                if (x % 11 != 0 && x % 1_999 > 0) {
                    avgPriceSum = avgPriceSum.add(BigDecimal.valueOf((x % 1_999) * 25L, 2));
                    avgReads++;
                }
            }
            final BigDecimal avgPrice = avgPriceSum.divide(BigDecimal.valueOf(avgReads), 2, RoundingMode.HALF_EVEN);
            final int[] predReads = {avgReads, avgReads, avgReads, 12_000, 0, 0};
            final String[][] expectedByJoinPred = new String[4][6];
            for (int ji = 0; ji < 4; ji++) {
                for (int pi = 0; pi < 6; pi++) {
                    final long[] cnt = new long[5];
                    final long[] sumId = new long[5];
                    for (int x = 1; x <= 12_000; x++) {
                        final int k = x % 700;
                        final int g = x % 5;
                        final BigDecimal price = x % 11 != 0 ? BigDecimal.valueOf((x % 1_999) * 25L, 2) : null;
                        final boolean pass = switch (pi) {
                            case 0 -> price != null && price.compareTo(avgPrice) > 0;
                            case 1 -> price != null && price.compareTo(avgPrice) > 0 && g != 2;
                            case 2 -> g == 1 || (price != null && price.compareTo(avgPrice) <= 0);
                            case 3 -> x > 6_000;
                            case 4 -> price != null;
                            case 5 -> price == null;
                            default -> throw new AssertionError();
                        };
                        if (!pass) {
                            continue;
                        }
                        final boolean inBd = k >= 3 && k <= 600 && k % 3 == 0;
                        final boolean emit = switch (ji) {
                            case 0, 2 -> inBd;
                            case 1 -> true;
                            case 3 -> !inBd;
                            default -> throw new AssertionError();
                        };
                        if (emit) {
                            cnt[g]++;
                            sumId[g] += x;
                        }
                    }
                    final StringBuilder sb = new StringBuilder("g\tc\ts\n");
                    for (int g = 0; g < 5; g++) {
                        if (cnt[g] > 0) {
                            sb.append(g).append('\t').append(cnt[g]).append('\t').append(sumId[g]).append('\n');
                        }
                    }
                    expectedByJoinPred[ji][pi] = sb.toString();
                }
            }
            final long[] bCnt = new long[5];
            final long[] bSumId = new long[5];
            final long[] bSumV = new long[5];
            for (int x = 1; x <= 12_000; x++) {
                final int k = x % 700;
                if (k >= 3 && k % 3 == 0 && k / 3 <= 124) {
                    final int g = x % 5;
                    bCnt[g]++;
                    bSumId[g] += x;
                    bSumV[g] += k / 3;
                }
            }
            final StringBuilder buildFilteredSb = new StringBuilder("g\tc\ts\tt\n");
            for (int g = 0; g < 5; g++) {
                if (bCnt[g] > 0) {
                    buildFilteredSb.append(g).append('\t').append(bCnt[g]).append('\t').append(bSumId[g]).append('\t').append(bSumV[g]).append('\n');
                }
            }
            final String buildFilteredExpected = buildFilteredSb.toString();
            try {
                for (boolean isParquet : new boolean[]{false, true}) {
                    final String probe = isParquet ? "read_parquet('pr.parquet')" : "pr";
                    final String build = isParquet ? "read_parquet('bd.parquet')" : "bd";
                    for (int ji = 0; ji < joins.length; ji++) {
                        final String[] join = joins[ji];
                        for (int pi = 0; pi < predicates.length; pi++) {
                            final String predicate = predicates[pi];
                            final String head = "SELECT p.g, count() c, sum(p.id) s FROM ";
                            final String sql = head + probe + join[1].replace("%b", build).replace("%p", predicate) + " GROUP BY p.g ORDER BY p.g";
                            final String expected = expectedByJoinPred[ji][pi];
                            final String plan = explainBatch(compiler, context, sql).replaceAll(" +", " ");
                            // the scan, its filter and the probes run in the same drivers, which hand no rows over; the
                            // dictionary of one column does not decide the OR of two
                            final String mark = predicate.contains(" OR ") ? "| 7 | S3 |" : "|* 7 | S3 |";
                            TestUtils.assertContains(sql, plan, "└─" + join[0] + " | | 4 |\n|* 6 | S3 | " + (isParquet
                                    ? "├─Filter | | 4 |\n" + mark + " │ ├─Function Scan | read_parquet | 4 |" : "├─Table Scan | pr | 4 |"));
                            TestUtils.assertNotContains(sql, plan, "serial order");
                            Assert.assertEquals(plan, 2, plan.split("Subquery #", -1).length);
                            assertParallelBatchOrdered(compiler, context, sql, expected);
                            for (boolean isReversed : new boolean[]{false, true}) {
                                engine.getBatchTestHooks().setLaneOrderReversed(isReversed);
                                TestLatchedCounterFunctionFactory.reset(null);
                                Assert.assertEquals(sql, expected, printRows(compiler, context, sql, QueryEngine.BATCH));
                                Assert.assertEquals(sql, predReads[pi], TestLatchedCounterFunctionFactory.getCount());
                            }
                            engine.getBatchTestHooks().setLaneOrderReversed(false);
                        }
                        // a sub-query of more than one row fails as the first driver opens, at its position, and the next
                        // execution reads it again
                        final String failing = "SELECT count() c FROM " + probe + join[1].replace("%b", build).replace("%p", "p.price > (SELECT price FROM pr WHERE id < 3)");
                        for (int i = 0; i < 2; i++) {
                            final QueryEngine previousEngine = context.getQueryEngine();
                            context.setQueryEngine(QueryEngine.BATCH);
                            try (RecordCursorFactory factory = compiler.compile(failing, context).getRecordCursorFactory();
                                 RecordCursor cursor = factory.getCursor(context)) {
                                cursor.hasNext();
                                Assert.fail(failing);
                            } catch (SqlException | CairoException e) {
                                if (!isExplicitRead() || !isParquet) {
                                    Assert.assertTrue(failing + ": " + e, e instanceof SqlException);
                                }
                                final FlyweightMessageContainer msg = (FlyweightMessageContainer) e;
                                Assert.assertEquals(failing, failing.indexOf("(SELECT price") + 1, msg.getPosition());
                                TestUtils.assertEquals(failing, "scalar sub-query returned more than one row", msg.getFlyweightMessage());
                            } finally {
                                context.setQueryEngine(previousEngine);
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
                        Assert.assertEquals(sql, buildFilteredExpected, printRows(compiler, context, sql, QueryEngine.BATCH));
                        Assert.assertEquals(sql, 12_000, TestLatchedCounterFunctionFactory.getCount());
                        assertParallelBatchOrdered(compiler, context, sql, buildFilteredExpected);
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
            final long t0 = parseMicros("2024-01-01T00:00:00.000000Z");
            final String[] shapeExpected = new String[SHARED_OBJECT_SHAPES.length];
            final boolean[] shapeOrdered = new boolean[SHARED_OBJECT_SHAPES.length];
            // 0: so_t JOIN so_u ON k JOIN so_b ON so_t.k = so_b.lo
            final StringBuilder s0 = new StringBuilder("id\tw\tc\n");
            // 1: so_t FULL JOIN so_u ON k
            final StringBuilder s1 = new StringBuilder("id\tk\tw\n");
            // 2: so_t FULL JOIN so_u ON k LEFT JOIN so_b ON so_u.k = so_b.lo
            final StringBuilder s2 = new StringBuilder("id\tk\tc\n");
            // 4: so_t FULL JOIN so_b ON so_t.k > so_b.lo + 90
            final StringBuilder s4 = new StringBuilder("id\tc\n");
            // 5: so_t JOIN so_b ON so_t.k > so_b.lo + 80 FULL JOIN so_u ON so_t.k = so_u.k - 50
            final StringBuilder s5 = new StringBuilder("id\tc\tw\n");
            // 8: (so_t WHERE id % 3 = 0 LIMIT 5_000) a JOIN so_u ON a.k = so_u.k
            final StringBuilder s8 = new StringBuilder("id\tw\n");
            // 9 & 10: ASOF JOIN so_q ON (k) [JOIN so_u]
            final StringBuilder s9 = new StringBuilder("id\tx\n");
            final StringBuilder s10 = new StringBuilder("id\tx\tw\n");
            // 12: GROUP BY k ORDER BY k
            final long[] sumIdByK = new long[100];
            // 15: WHERE s ~ '^a' (even id)
            final StringBuilder s15 = new StringBuilder("id\n");
            // 16: WHERE v > max(so_u.w) (1500)
            final StringBuilder s16 = new StringBuilder("id\n");
            // 19: HORIZON JOIN so_q ON (k) LIST (-5s, 0s)
            final StringBuilder s19 = new StringBuilder("id\toffset\tx\n");
            // 20: WINDOW JOIN so_q ON (k) RANGE BETWEEN 10s PRECEDING AND 10s FOLLOWING (default INCLUDE PREVAILING)
            final StringBuilder s20 = new StringBuilder("id\ts\n");
            final List<long[]> vRows = new ArrayList<>(20_000);
            for (int id = 1; id <= 20_000; id++) {
                final int k = id % 100;
                final int w = (k + 1) * 10;
                final long v = (id * 7_919L) % 20_011L;
                vRows.add(new long[]{id, v});
                sumIdByK[k] += id;
                if (k >= 3 && k % 3 == 0) {
                    s0.append(id).append('\t').append(w).append('\t').append(k / 3).append('\n');
                    s2.append(id).append('\t').append(k).append('\t').append(k / 3).append('\n');
                } else {
                    s2.append(id).append('\t').append(k).append("\tnull\n");
                }
                s1.append(id).append('\t').append(k).append('\t').append(w).append('\n');
                if (k > 93) {
                    s4.append(id).append("\t1\n");
                    if (k > 96) {
                        s4.append(id).append("\t2\n");
                    }
                } else {
                    s4.append(id).append("\tnull\n");
                }
                if (k > 83) {
                    final int uW = (k + 51) * 10;
                    for (int c = 1; c * 3 + 80 < k; c++) {
                        s5.append(id).append('\t').append(c).append('\t').append(uW).append('\n');
                    }
                }
                if (id % 3 == 0 && id <= 15_000) {
                    s8.append(id).append('\t').append(w).append('\n');
                }
                final int qMax = Math.min(3_000, 1 + (id - 1) / 7);
                final int qx = qMax - ((qMax % 100 - k + 100) % 100);
                final String qxStr = qx >= 1 ? Integer.toString(qx) : "null";
                s9.append(id).append('\t').append(qxStr).append('\n');
                s10.append(id).append('\t').append(qxStr).append('\t').append(w).append('\n');
                if (id % 2 == 0) {
                    s15.append(id).append('\n');
                }
                if (v > 1_500) {
                    s16.append(id).append('\n');
                }
                for (int offSec : new int[]{-5, 0}) {
                    final int tSec = (id - 1) + offSec;
                    final String hStr;
                    if (tSec < 0) {
                        hStr = "null";
                    } else {
                        final int hMax = Math.min(3_000, 1 + tSec / 7);
                        final int hx = hMax - ((hMax % 100 - k + 100) % 100);
                        hStr = hx >= 1 ? Integer.toString(hx) : "null";
                    }
                    s19.append(id).append('\t').append(offSec * 1_000_000L).append('\t').append(hStr).append('\n');
                }
                final int tSec = id - 1;
                final int loSec = tSec - 10;
                final int hiSec = tSec + 10;
                final int qWinMin = loSec <= 0 ? 1 : 1 + (loSec + 6) / 7;
                final int qWinMax = Math.min(3_000, 1 + hiSec / 7);
                long wSum = 0;
                boolean hasAny = false;
                boolean hasAtLo = false;
                for (int q = qWinMin + ((k - qWinMin % 100 + 100) % 100); q <= qWinMax; q += 100) {
                    wSum += q;
                    hasAny = true;
                    if (7 * (q - 1) == loSec) {
                        hasAtLo = true;
                    }
                }
                if (!hasAtLo && loSec > 0) {
                    final int prevMax = Math.min(3_000, 1 + (loSec - 1) / 7);
                    final int prev = prevMax - ((prevMax % 100 - k + 100) % 100);
                    if (prev >= 1) {
                        wSum += prev;
                        hasAny = true;
                    }
                }
                s20.append(id).append('\t').append(hasAny ? Long.toString(wSum) : "null").append('\n');
            }
            // Unmatched right rows for 1, 2, 3, 4, 5
            final StringBuilder s3 = new StringBuilder("id\tk\tc\n");
            for (int uk = 100; uk <= 149; uk++) {
                s1.append("null\t").append(uk).append('\t').append((uk + 1) * 10).append('\n');
                s2.append("null\t").append(uk).append('\t').append(uk <= 120 && uk % 3 == 0 ? Integer.toString(uk / 3) : "null").append('\n');
                for (int c = 1; c <= 40 && c * 3 + 100 < uk; c++) {
                    s3.append("null\t").append(uk).append('\t').append(c).append('\n');
                }
            }
            for (int c = 3; c <= 40; c++) {
                s4.append("null\t").append(c).append('\n');
            }
            for (int uk = 0; uk <= 133; uk++) {
                s5.append("null\tnull\t").append((uk + 1) * 10).append('\n');
            }
            // 11: ORDER BY v DESC LIMIT 10
            vRows.sort((r1, r2) -> Long.compare(r2[1], r1[1]));
            final StringBuilder s11 = new StringBuilder("id\tv\n");
            for (int i = 0; i < 10; i++) {
                s11.append(vRows.get(i)[0]).append('\t').append(vRows.get(i)[1]).append('\n');
            }
            // 12 & 17: GROUP BY k ORDER BY k
            final StringBuilder s12 = new StringBuilder("k\ttotal\n");
            final StringBuilder s17 = new StringBuilder("k\tc\n");
            for (int k = 0; k < 100; k++) {
                s12.append(k).append('\t').append(sumIdByK[k]).append('\n');
                s17.append(k).append('\t').append(200 + (k == 0 ? 49 : 50)).append('\n');
            }
            // 13 & 14: SAMPLE BY 10m ALIGN TO FIRST OBSERVATION
            final StringBuilder s13 = new StringBuilder("ts\tc\ttotal\n");
            final StringBuilder s14 = new StringBuilder("ts\tc\ttotal\n");
            for (int b = 0; b * 600 < 20_000; b++) {
                final long loId = b * 600L + 1;
                final long hiId = Math.min(20_000L, (b + 1) * 600L);
                final long cnt = hiId - loId + 1;
                final long sum = cnt * (loId + hiId) / 2;
                final String bTs = formatTimestamp(t0 + b * 600_000_000L);
                s13.append(bTs).append('\t').append(cnt).append('\t').append(sum).append('\n');
                s14.append(bTs).append('\t').append(cnt).append('\t').append(sum * 2).append('\n');
            }
            // 21: LATERAL
            final StringBuilder s21 = new StringBuilder("k\tid\n");
            for (int uk = 0; uk < 100; uk++) {
                for (int id = uk == 0 ? 100 : uk; id < 300; id += 100) {
                    s21.append(uk).append('\t').append(id).append('\n');
                }
                for (int id = 19_901; id <= 20_000; id++) {
                    if (id % 100 == uk) {
                        s21.append(uk).append('\t').append(id).append('\n');
                    }
                }
            }
            shapeExpected[0] = s0.toString();
            shapeExpected[1] = s1.toString();
            shapeExpected[2] = s2.toString();
            shapeExpected[3] = s3.toString();
            shapeExpected[4] = s4.toString();
            shapeExpected[5] = s5.toString();
            shapeExpected[6] = "count\n20000\n";
            shapeOrdered[6] = true;
            shapeExpected[7] = "count\n20050\n";
            shapeOrdered[7] = true;
            shapeExpected[8] = s8.toString();
            shapeExpected[9] = s9.toString();
            shapeOrdered[9] = true;
            shapeExpected[10] = s10.toString();
            shapeExpected[11] = s11.toString();
            shapeOrdered[11] = true;
            shapeExpected[12] = s12.toString();
            shapeOrdered[12] = true;
            shapeExpected[13] = s13.toString();
            shapeOrdered[13] = true;
            shapeExpected[14] = s14.toString();
            shapeOrdered[14] = true;
            shapeExpected[15] = s15.toString();
            shapeOrdered[15] = true;
            shapeExpected[16] = s16.toString();
            shapeOrdered[16] = true;
            shapeExpected[17] = s17.toString();
            shapeOrdered[17] = true;
            shapeExpected[18] = "count\n100\n";
            shapeOrdered[18] = true;
            shapeExpected[19] = s19.toString();
            shapeOrdered[19] = true;
            shapeExpected[20] = s20.toString();
            shapeOrdered[20] = true;
            shapeExpected[21] = s21.toString();
            shapeOrdered[21] = true;
            engine.getBatchTestHooks().setLaneOrderReversed(true);
            try {
                for (int si = 0; si < SHARED_OBJECT_SHAPES.length; si++) {
                    assertSharedObjectExecutionsBatch(compiler, context, SHARED_OBJECT_SHAPES[si], shapeExpected[si], shapeOrdered[si]);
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
                    final Map<Long, double[]> sums = new HashMap<>();
                    for (int x = 1; x <= rows; x++) {
                        final long k = rows == 2048 ? (x - 2048L) : (x % 23 == 0 ? Numbers.LONG_NULL : (x - 1L) % 67L);
                        final double[] st = sums.computeIfAbsent(k, _ -> new double[2]);
                        if (x % 7 != 1) {
                            st[0] += x - 9;
                            st[1] = 1;
                        }
                    }
                    final StringBuilder expectedSb = new StringBuilder("k\ts\n");
                    for (Map.Entry<Long, double[]> e : sums.entrySet()) {
                        final long k = e.getKey();
                        final double[] st = e.getValue();
                        expectedSb.append(k == Numbers.LONG_NULL ? "null" : Long.toString(k)).append('\t')
                                .append(st[1] == 0 ? "null" : formatDouble(st[0])).append('\n');
                    }
                    context.setQueryEngine(QueryEngine.BATCH);
                    final String first = printFactoryRows(factory, context);
                    // Without ORDER BY the groups have no order, from execution to execution.
                    Assert.assertEquals(expectedSb.toString().lines().sorted().toList(), first.lines().sorted().toList());
                    TestUtils.assertEquals(sortedRows(first), sortedRows(printFactoryRows(factory, context)));
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
            // Final table state has 17 rows: k = x - 1 (0..16), v = null for x % 7 == 1 else (x - 9)
            final StringBuilder ordSum = new StringBuilder("k\ts\n");
            final StringBuilder ordFilt = new StringBuilder("k\tsum\n");
            final StringBuilder ordMul = new StringBuilder("k\tsum\tcount\n");
            final StringBuilder ordExtra = new StringBuilder("k\tsum\n");
            final StringBuilder evenExtra = new StringBuilder("k\textra\n");
            for (int x = 1; x <= 17; x++) {
                final int k = x - 1;
                final boolean vNull = x % 7 == 1;
                final double v = x - 9;
                ordSum.append(k).append('\t').append(vNull ? "null" : formatDouble(v)).append('\n');
                ordFilt.append(k).append('\t').append(!vNull && v > 2 ? formatDouble(v) : "null").append('\n');
                ordMul.append(k).append('\t').append(vNull ? "null" : formatDouble(v * 2)).append("\t1\n");
                ordExtra.append(k).append("\tnull\n");
                if (k % 2 == 0) {
                    evenExtra.append(k).append("\tnull\n");
                }
            }
            assertParallelBatchOrdered(compiler, context, sql + " ORDER BY k", ordSum);
            assertParallelBatchOrdered(compiler, context, "SELECT k, sum(v) FILTER (WHERE v > 2) FROM small_sum GROUP BY k ORDER BY k", ordFilt);
            assertParallelBatchOrdered(compiler, context, "SELECT k, sum(v * 2), count() FROM small_sum GROUP BY k ORDER BY k", ordMul);
            engine.execute("ALTER TABLE small_sum ADD COLUMN extra DOUBLE", context);
            assertParallelBatchOrdered(compiler, context, "SELECT k, sum(extra) FROM small_sum GROUP BY k ORDER BY k", ordExtra);
            assertParallelBatchOrdered(compiler, context, "SELECT k, extra FROM small_sum WHERE k % 2 = 0", evenExtra);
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
                final LongList ks = new LongList();
                for (int x = 1; x <= 17; x++) {
                    ks.add(x == 7 ? Numbers.LONG_NULL : x - 9L);
                }
                for (int i = 0; i < 2; i++) {
                    for (long divisor : new long[]{0, Numbers.LONG_NULL, -3, 3, -1, 1, Long.MAX_VALUE}) {
                        final long rhs = divisor == 0 ? Numbers.LONG_NULL : 0;
                        context.getBindVariableService().setLong(0, divisor);
                        context.getBindVariableService().setLong(1, rhs);
                        final StringBuilder expected = new StringBuilder("k\n");
                        for (int idx = 0, n = ks.size(); idx < n; idx++) {
                            final long k = ks.getQuick(idx);
                            final long rem = (divisor == 0 || divisor == Numbers.LONG_NULL || k == Numbers.LONG_NULL)
                                    ? Numbers.LONG_NULL
                                    : (k % divisor);
                            if (rem != rhs) {
                                expected.append(k == Numbers.LONG_NULL ? "null" : Long.toString(k)).append('\n');
                            }
                        }
                        TestUtils.assertEquals(expected, printFactoryRows(factory, context));
                    }
                    if (i == 0) {
                        engine.execute("INSERT INTO mod_scan SELECT x, timestamp_sequence('2020-01-01', 1000000) FROM long_sequence(8)", context);
                        for (int x = 1; x <= 8; x++) {
                            ks.add(x);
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
    public void testSmallScanReopensAcrossFrameBoundaries() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE small_scan (k LONG, v DOUBLE)", context);
            final String[] predicates = {"k % 7 = -1", "k % -7 != 2", "k % 10000 = 9999", "k > 3"};
            for (int pi = 0; pi < predicates.length; pi++) {
                final String sql = "SELECT k, v FROM small_scan WHERE " + predicates[pi];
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
                        final StringBuilder expected = new StringBuilder("k\tv\n");
                        for (int x = 1; x <= rows; x++) {
                            final long k = x % 19 == 0 ? Numbers.LONG_NULL : x - 500L;
                            final boolean pass = switch (pi) {
                                case 0 -> k != Numbers.LONG_NULL && k % 7 == -1;
                                case 1 -> (k == Numbers.LONG_NULL ? Numbers.LONG_NULL : k % -7) != 2;
                                case 2 -> k != Numbers.LONG_NULL && k % 10_000 == 9_999;
                                case 3 -> k != Numbers.LONG_NULL && k > 3;
                                default -> throw new AssertionError();
                            };
                            if (pass) {
                                expected.append(k == Numbers.LONG_NULL ? "null" : Long.toString(k)).append('\t').append(formatDouble(x)).append('\n');
                            }
                        }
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
            final List<Integer> sortedIds = new ArrayList<>(10_000);
            final String[] rK = new String[10_001];
            for (int id = 1; id <= 10_000; id++) {
                rK[id] = Integer.toString(id % 811);
                sortedIds.add(id);
            }
            sortedIds.sort((a, b) -> {
                final int cmp = rK[a].compareTo(rK[b]);
                return cmp != 0 ? cmp : Integer.compare(b, a);
            });
            final StringBuilder fullSorted = new StringBuilder("id\tpayload\n");
            final StringBuilder tailSorted = new StringBuilder("id\tpayload\n");
            for (int i = 0; i < sortedIds.size(); i++) {
                final int id = sortedIds.get(i);
                final String line = id + "\t" + lpad(Integer.toString(id), 30, '0') + "\n";
                fullSorted.append(line);
                if (i >= sortedIds.size() - 2_700) {
                    tailSorted.append(line);
                }
            }
            assertParallelBatchOrdered(compiler, context, "select id, payload from r order by k, id desc", fullSorted);
            assertParallelBatchOrdered(compiler, context, "select id, payload from r order by k, id desc limit -2700", tailSorted);
            for (int limit : new int[]{17, 0, 9_500}) {
                final StringBuilder joinExpected = new StringBuilder("id\tid1\tpayload\n");
                for (int pid = 1; pid <= 8; pid++) {
                    final int pk = pid * 113;
                    boolean matched = false;
                    if (pk < 811) {
                        for (int bid = pk; bid <= limit; bid += 811) {
                            if (bid % 3 != 0) {
                                joinExpected.append(pid).append('\t').append(bid).append('\t')
                                        .append(lpad(Integer.toString(bid), 30, '0')).append('\n');
                                matched = true;
                            }
                        }
                    }
                    if (!matched) {
                        joinExpected.append(pid).append("\tnull\t\n");
                    }
                }
                final String build = "(select * from r where id <= " + limit + ") b";
                assertParallelBatchUnordered(compiler, context, "select p.id, b.id, b.payload from p left join " + build
                        + " on p.k = b.k and b.id % 3 <> 0", joinExpected);
            }
        });
    }

    @Test
    public void testSortLargeAcrossPageFramesMatchesLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            final TableData all = TableData.read(engine, "all_types");
            final String header = String.join("\t", all.colNames) + "\n";
            final int cInt = all.col("a_int"), cVc = all.col("a_varchar"), cBool = all.col("a_boolean");
            final int cSym = all.col("a_symbol"), cLong = all.col("a_long"), cDbl = all.col("a_double");
            final List<Integer> allIdx = new ArrayList<>(all.rowCount);
            final List<Integer> boolIdx = new ArrayList<>();
            for (int r = 0; r < all.rowCount; r++) {
                allIdx.add(r);
                if (all.getBool(r, cBool)) {
                    boolIdx.add(r);
                }
            }
            allIdx.sort((r1, r2) -> {
                final int cmp = Integer.compare(all.getInt(r1, cInt), all.getInt(r2, cInt));
                return cmp != 0 ? cmp : compareVarchar(all.getStr(r2, cVc), all.getStr(r1, cVc));
            });
            final StringBuilder exp1 = new StringBuilder(header);
            for (int r : allIdx) {
                exp1.append(all.printRow(r)).append('\n');
            }
            boolIdx.sort((r1, r2) -> {
                final String s1 = all.getStr(r1, cSym);
                final String s2 = all.getStr(r2, cSym);
                final int cmp = s1 == null && s2 == null ? 0 : s1 == null ? 1 : s2 == null ? -1 : Chars.compare(s2, s1);
                return cmp != 0 ? cmp : Long.compare(all.getLong(r1, cLong), all.getLong(r2, cLong));
            });
            final StringBuilder exp2 = new StringBuilder(header);
            for (int r : boolIdx) {
                exp2.append(all.printRow(r)).append('\n');
            }
            allIdx.clear();
            for (int r = 0; r < all.rowCount; r++) {
                allIdx.add(r);
            }
            allIdx.sort((r1, r2) -> {
                final double d1 = all.getDouble(r1, cDbl);
                final double d2 = all.getDouble(r2, cDbl);
                final boolean n1 = Double.isNaN(d1);
                final boolean n2 = Double.isNaN(d2);
                if (n1 && n2) {
                    return 0;
                }
                if (n1) {
                    return -1;
                }
                if (n2) {
                    return 1;
                }
                return Double.compare(d1, d2);
            });
            final StringBuilder exp3 = new StringBuilder(header);
            for (int i = 0; i < 2_500; i++) {
                exp3.append(all.printRow(allIdx.get(i))).append('\n');
            }
            sqlExecutionContext.changePageFrameSizes(100, 1_000);
            try {
                assertBatch("SELECT * FROM all_types ORDER BY a_int, a_varchar DESC", exp1.toString(), null);
                assertBatch("SELECT * FROM all_types WHERE a_boolean ORDER BY a_symbol DESC, a_long", exp2.toString(), null);
                assertBatch("SELECT * FROM all_types ORDER BY a_double LIMIT 2_500", exp3.toString(), null);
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
                    TestUtils.printSql(compiler, execution, "SELECT k,sum(v) total FROM agg ORDER BY k", actual);
                    TestUtils.assertEquals("k\ttotal\n0\tnull\n1\t-9223372036854775807\n2\tnull\n3\t7\n4\tnull\n", actual);
                    TestUtils.printSql(compiler, execution, "SELECT top_key,sum(v) total FROM frames", actual);
                    TestUtils.assertEquals("top_key\ttotal\nnull\t-9223372036854775807\n", actual);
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
                varchars.of(value);
                final StringSink arrSink = new StringSink();
                ArrayTypeDriver.arrayToJson(varchars, arrSink, NoopArrayWriteState.INSTANCE);
                final String formattedArray = arrSink.toString();
                for (String[] query : new String[][]{
                        {"SELECT y.id, x.arr FROM big y JOIN (SELECT id, $1 arr FROM big) x ON x.id = y.id WHERE y.id % 25_000 = 0",
                                "id\tarr\n25000\t%1$s\n50000\t%1$s\n75000\t%1$s\n100000\t%1$s\n"},
                        {"SELECT x.id, x.arr, y.id id1 FROM (SELECT id, $1 arr FROM big) x JOIN big y ON x.id = y.id WHERE y.id % 25_000 = 0",
                                "id\tarr\tid1\n25000\t%1$s\t25000\n50000\t%1$s\t50000\n75000\t%1$s\t75000\n100000\t%1$s\t100000\n"},
                        {"SELECT id, arr, lag(id) OVER (ORDER BY id) l FROM (SELECT id, $1 arr FROM big UNION ALL SELECT id + 100_000, $1 FROM big) LIMIT -3",
                                "id\tarr\tl\n199998\t%1$s\t199997\n199999\t%1$s\t199998\n200000\t%1$s\t199999\n"}
                }) {
                    final String expected = String.format(query[1], formattedArray);
                    for (boolean bindBeforeCompile : new boolean[]{false, true}) {
                        withQueryEngine(QueryEngine.BATCH, () -> {
                            bindVariableService.clear();
                            if (bindBeforeCompile) {
                                varchars.of(value);
                                bindVariableService.setArray(0, varchars);
                            } else {
                                bindVariableService.define(0, weakVarchar, 0);
                            }
                            try (RecordCursorFactory batch = select(query[0])) {
                                if (!bindBeforeCompile) {
                                    varchars.of(value);
                                    bindVariableService.setArray(0, varchars);
                                }
                                assertFactory(batch).withContext(sqlExecutionContext).inferTimestamp().inferRandomAccess().sizeMayVary()
                                        .returns(expected);
                            }
                        });
                    }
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
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select("SELECT r FROM " + rows + " ORDER BY (r).i DESC");
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    for (int i = 4_111; i > 0; i--) {
                        Assert.assertTrue(cursor.hasNext());
                        final Record row = cursor.getRecord().getRecord(0);
                        Assert.assertEquals(i, row.getInt(0));
                        final String expectedSym = "v" + i % 43;
                        TestUtils.assertEquals(expectedSym, row.getSymA(1));
                        TestUtils.assertEquals(expectedSym, row.getSymB(1));
                    }
                    Assert.assertFalse(cursor.hasNext());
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
            final String[] queries = {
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
            };
            final int[][] sizes = {{1, 1}, {1, 0}, {0, 1}, {5_000, 3_000}, {1, 2_000}, {40, 1}, {1, 1}};
            final long[] horOffsets = {-2_000_000L, 0L, 3_000_000L};
            for (int qi = 0; qi < queries.length; qi++) {
                final String sql = queries[qi];
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    for (int i = 0; i < sizes.length; i++) {
                        for (int side = 0; side < 2; side++) {
                            final String table = side == 0 ? "m" : "s";
                            engine.execute("TRUNCATE TABLE " + table, context);
                            // the symbols have other ids each time
                            engine.execute("INSERT INTO " + table + " SELECT x, 'k' || (x * " + (i + 1) + " % 7), 'text ' || x || ' of " + i
                                    + "', timestamp_sequence('2024-01-01', 1_500_000) FROM long_sequence(" + sizes[i][side] + ")", context);
                        }
                        final int mN = sizes[i][0];
                        final int sN = sizes[i][1];
                        final long[] mTs = new long[mN];
                        final Object[] mK = new Object[mN];
                        for (int x = 1; x <= mN; x++) {
                            mTs[x - 1] = (x - 1L) * 1_500_000L;
                            mK[x - 1] = (x * (i + 1)) % 7;
                        }
                        final long[] sTs = new long[sN];
                        final Object[] sK = new Object[sN];
                        for (int y = 1; y <= sN; y++) {
                            sTs[y - 1] = (y - 1L) * 1_500_000L;
                            sK[y - 1] = (y * (i + 1)) % 7;
                        }
                        final StringBuilder expected = new StringBuilder();
                        switch (qi) {
                            case 0, 1, 2, 3 -> {
                                expected.append("id\tid1\tk\tt\n");
                                final int[] match = switch (qi) {
                                    case 0, 2 -> asofJoinMatches(mTs, mK, sTs, sK, false, -1);
                                    case 1 -> asofJoinMatches(mTs, null, sTs, null, false, -1);
                                    case 3 -> asofJoinMatches(mTs, mK, sTs, sK, true, -1);
                                    default -> throw new AssertionError();
                                };
                                final int mult = qi == 2 ? 2 : 1;
                                for (int mi = 0; mi < mN; mi++) {
                                    final int si = match[mi];
                                    expected.append(mi + 1).append('\t');
                                    if (si >= 0) {
                                        final int sid = si + 1;
                                        expected.append((long) sid * mult).append("\tk").append(sK[si]).append("\ttext ").append(sid).append(" of ").append(i).append('\n');
                                    } else {
                                        expected.append("null\t\t\n");
                                    }
                                }
                            }
                            case 4 -> {
                                expected.append("id\tt\tid1\tk\tt1\n");
                                for (int[] p : spliceJoinPairs(mTs, mK, sTs, sK)) {
                                    if (p[0] >= 0) {
                                        expected.append(p[0] + 1).append("\ttext ").append(p[0] + 1).append(" of ").append(i).append('\t');
                                    } else {
                                        expected.append("null\t\t");
                                    }
                                    if (p[1] >= 0) {
                                        final int sid = p[1] + 1;
                                        expected.append(sid).append("\tk").append(sK[p[1]]).append("\ttext ").append(sid).append(" of ").append(i).append('\n');
                                    } else {
                                        expected.append("null\t\t\n");
                                    }
                                }
                            }
                            case 5, 6 -> {
                                expected.append("id\toffset\tid1\tt\n");
                                final int[][] hm = qi == 5
                                        ? horizonJoinMatches(mTs, mK, sTs, sK, horOffsets)
                                        : horizonJoinMatches(mTs, null, sTs, null, horOffsets);
                                final int mult = qi == 6 ? 2 : 1;
                                for (int mi = 0; mi < mN; mi++) {
                                    for (int oi = 0; oi < horOffsets.length; oi++) {
                                        final int si = hm[mi][oi];
                                        expected.append(mi + 1).append('\t').append(horOffsets[oi]).append('\t');
                                        if (si >= 0) {
                                            final int sid = si + 1;
                                            expected.append((long) sid * mult).append("\ttext ").append(sid).append(" of ").append(i).append('\n');
                                        } else {
                                            expected.append("null\t\n");
                                        }
                                    }
                                }
                            }
                            case 7, 9 -> {
                                expected.append("id\tc\tn\n");
                                final boolean incPrev = qi == 9;
                                final int mult = qi == 9 ? 2 : 1;
                                for (int x = 1; x <= mN; x++) {
                                    final int mk = (int) mK[x - 1];
                                    final int yLo = Math.max(1, x - 2);
                                    final int yHi = Math.min(sN, x + 2);
                                    int cnt = 0;
                                    long sum = 0;
                                    boolean hasAtLo = false;
                                    for (int y = yLo; y <= yHi; y++) {
                                        if ((int) sK[y - 1] == mk) {
                                            cnt++;
                                            sum += (long) y * mult;
                                            if (y == x - 2) {
                                                hasAtLo = true;
                                            }
                                        }
                                    }
                                    if (incPrev && !hasAtLo) {
                                        for (int y = Math.min(sN, x - 3); y >= 1; y--) {
                                            if ((int) sK[y - 1] == mk) {
                                                cnt++;
                                                sum += (long) y * mult;
                                                break;
                                            }
                                        }
                                    }
                                    expected.append(x).append('\t').append(cnt).append('\t')
                                            .append(cnt == 0 ? "null" : Long.toString(sum)).append('\n');
                                }
                            }
                            case 8 -> {
                                expected.append("id\tc\tn\n");
                                for (int x = 1; x <= mN; x++) {
                                    final int yLo = Math.max(1, x - 2);
                                    final int yHi = Math.min(sN, x + 2);
                                    int cnt = 0;
                                    long maxVal = Long.MIN_VALUE;
                                    boolean hasAtLo = false;
                                    for (int y = yLo; y <= yHi; y++) {
                                        if (y > x - 9) {
                                            cnt++;
                                            if (y > maxVal) {
                                                maxVal = y;
                                            }
                                            if (y == x - 2) {
                                                hasAtLo = true;
                                            }
                                        }
                                    }
                                    if (!hasAtLo) {
                                        for (int y = Math.min(sN, x - 3); y >= 1; y--) {
                                            if (y > x - 9) {
                                                cnt++;
                                                if (y > maxVal) {
                                                    maxVal = y;
                                                }
                                                break;
                                            }
                                        }
                                    }
                                    expected.append(x).append('\t').append(cnt).append('\t')
                                            .append(cnt == 0 ? "null" : Long.toString(maxVal)).append('\n');
                                }
                            }
                            default -> throw new AssertionError();
                        }
                        TestUtils.assertEquals(sql, expected, printFactoryRows(factory, context));
                        // an execution that ends early, or fails, leaves nothing behind either
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            cursor.hasNext();
                        }
                        final boolean isWithinLimit = memoryFloorRows(factory, context, 512, new StringSink()) != null;
                        Assert.assertTrue(sql, sizes[i][0] < 5_000 || !isWithinLimit);
                        TestUtils.assertEquals(sql, expected, printFactoryRows(factory, context));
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
                for (String[] testCase : new String[][]{
                        {"ts, k limit 5", "id\n4\n3\n2\n1\n8\n"},
                        {"k limit 3", "id\n41\n42\n43\n"},
                        {"k limit 2,5", "id\n43\n44\n45\n"},
                        {"k limit -3", "id\n91\n182\n273\n"}
                }) {
                    final String sql = "select id from t order by " + testCase[0];
                    assertParallelBatchOrdered(compiler, context, sql, testCase[1]);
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
            assertBatch(sql, expected, null);
        });
    }

    private static final Object NULL_KEY = new Object();

    private static int[] asofJoinMatches(long[] mTs, @Nullable Object[] mKeys, long[] sTs, @Nullable Object[] sKeys, boolean strictLt, long tolerance) {
        final int[] matches = new int[mTs.length];
        Arrays.fill(matches, -1);
        if (sTs.length == 0) {
            return matches;
        }
        if (mKeys == null) {
            int s = 0;
            int latest = -1;
            for (int m = 0; m < mTs.length; m++) {
                final long ts = mTs[m];
                while (s < sTs.length && (strictLt ? sTs[s] < ts : sTs[s] <= ts)) {
                    latest = s++;
                }
                if (latest >= 0 && (tolerance < 0 || ts - sTs[latest] <= tolerance)) {
                    matches[m] = latest;
                }
            }
            return matches;
        }
        final HashMap<Object, Integer> latestByKey = new HashMap<>();
        int s = 0;
        for (int m = 0; m < mTs.length; m++) {
            final long ts = mTs[m];
            while (s < sTs.length && (strictLt ? sTs[s] < ts : sTs[s] <= ts)) {
                latestByKey.put(sKeys[s], s);
                s++;
            }
            final Integer hit = latestByKey.get(mKeys[m]);
            if (hit != null && (tolerance < 0 || ts - sTs[hit] <= tolerance)) {
                matches[m] = hit;
            }
        }
        return matches;
    }

    private static void assertBatchLimitFromPool(String sql, CharSequence fullPool, int expectedCount, CharSequence actual) {
        final String[] actualRows = actual.toString().split("\n");
        Assert.assertEquals(sql, expectedCount + 1, actualRows.length);
        final String poolText = fullPool.toString();
        final String expectedHeader = poolText.split("\n", 2)[0];
        TestUtils.assertEquals(sql, expectedHeader, actualRows[0]);
        if (expectedCount == 0) {
            return;
        }
        final List<String> pool = poolText.lines().skip(1).sorted().collect(Collectors.toList());
        for (int i = 1; i < actualRows.length; i++) {
            final int idx = Collections.binarySearch(pool, actualRows[i]);
            Assert.assertTrue(sql + ": unexpected row " + actualRows[i], idx >= 0);
            pool.remove(idx);
        }
    }

    private static void assertOpenFailuresReleaseSharedObjectsBatch(
            CairoEngine engine,
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            CharSequence expected,
            boolean ordered
    ) throws Exception {
        final AtomicInteger steps = new AtomicInteger();
        final AtomicInteger failedStep = new AtomicInteger();
        engine.getBatchTestHooks().setPendingInjection((pipeline, sink, stage) -> {
            if (stage == BatchTestHooks.OPEN_STEP && steps.incrementAndGet() == failedStep.get()) {
                throw CairoException.nonCritical().put("injected open failure");
            }
        });
        final QueryEngine previousEngine = context.getQueryEngine();
        try {
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                int failures = 0;
                for (int step = 1; ; step++) {
                    steps.set(0);
                    failedStep.set(step);
                    try {
                        final String rows = printFactoryRows(factory, context);
                        Assert.assertTrue(sql + ": step " + step + " failed nothing", steps.get() < step);
                        TestUtils.assertEquals(sql, ordered ? expected : sortedRows(expected), ordered ? rows : sortedRows(rows));
                        break;
                    } catch (CairoException e) {
                        TestUtils.assertContains(sql, e.getFlyweightMessage(), "injected open failure");
                        failures++;
                    } finally {
                        failedStep.set(0);
                    }
                    Assert.assertEquals(sql, 0, engine.getBusyReaderCount());
                    final String recovered = printFactoryRows(factory, context);
                    TestUtils.assertEquals(sql, ordered ? expected : sortedRows(expected), ordered ? recovered : sortedRows(recovered));
                }
                Assert.assertTrue(sql, failures > 2);
            }
        } finally {
            context.setQueryEngine(previousEngine);
            engine.getBatchTestHooks().setPendingInjection(null);
        }
    }

    private static void assertParallelBatchLimited(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            CharSequence fullPool,
            int expectedDataRows
    ) throws SqlException {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            for (int i = 0; i < 2; i++) {
                assertBatchLimitFromPool(sql, fullPool, expectedDataRows, printFactoryRows(factory, context));
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static void assertParallelBatchOrdered(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            CharSequence expected
    ) throws SqlException {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            for (int i = 0; i < 2; i++) {
                TestUtils.assertEquals(sql, expected, printFactoryRows(factory, context));
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static void assertParallelBatchUnordered(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            CharSequence expected
    ) throws SqlException {
        final String sortedExpected = sortedRows(expected);
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            for (int i = 0; i < 2; i++) {
                TestUtils.assertEquals(sql, sortedExpected, sortedRows(printFactoryRows(factory, context)));
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static void assertPlanningFailuresFreeWhatTheyBuiltBatch(
            CairoEngine engine,
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            CharSequence expected,
            boolean ordered
    ) throws Exception {
        try (PlanningFailure failure = new PlanningFailure(engine)) {
            final String cmpExpected = ordered ? expected.toString() : sortedRows(expected);
            int failures = 0;
            for (int kind = 0; kind < PlanningFailure.KINDS; kind++) {
                for (int event = 1; ; event++) {
                    failure.failAt(kind, event);
                    final QueryEngine previousEngine = context.getQueryEngine();
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                        if (!failure.hasFired()) {
                            break;
                        }
                        failure.failAt(-1, 0);
                        final String rows = printFactoryRows(factory, context);
                        TestUtils.assertEquals(sql, cmpExpected, ordered ? rows : sortedRows(rows));
                    } catch (Throwable th) {
                        Assert.assertTrue(sql, failure.hasFired());
                        TestUtils.assertContains(sql + ": " + th, th.getMessage(), "injected planning failure");
                        failures++;
                    } finally {
                        failure.failAt(-1, 0);
                        context.setQueryEngine(previousEngine);
                    }
                    Assert.assertEquals(sql, 0, engine.getBusyReaderCount());
                }
            }
            Assert.assertTrue(sql, failures > 0);
            final String actual = printRows(compiler, context, sql, QueryEngine.BATCH);
            TestUtils.assertEquals(sql, cmpExpected, ordered ? actual : sortedRows(actual));
        }
    }

    private static void assertSharedObjectExecutionsBatch(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            CharSequence expected,
            boolean ordered
    ) throws Exception {
        final String cmpExpected = ordered ? expected.toString() : sortedRows(expected);
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (
                SqlExecutionContextImpl other = TestUtils.createSqlExecutionCtx(context.getCairoEngine(), context.getSharedQueryWorkerCount());
                RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                RecordCursor first = factory.getCursor(context);
                RecordCursor second = factory.getCursor(other)
        ) {
            final StringSink actual = new StringSink();
            for (int execution = 0; execution < 2; execution++) {
                final RecordCursor cursor = execution == 0 ? second : first;
                for (int pass = 0; pass < 2; pass++) {
                    CursorPrinter.println(cursor, factory.getMetadata(), actual);
                    TestUtils.assertEquals(sql, cmpExpected, ordered ? actual : sortedRows(actual));
                    cursor.toTop();
                }
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static int compareVarchar(@Nullable String a, @Nullable String b) {
        if (a == null && b == null) {
            return 0;
        }
        if (a == null) {
            return -1;
        }
        if (b == null) {
            return 1;
        }
        return Utf8s.compare(new Utf8String(a), new Utf8String(b));
    }

    private static String countKeyedJoin(int[] leftK, long[] leftId, int[] rightK, long[] rightV, int kind, int residualMode) {
        final Map<Integer, IntList> rightByKey = new HashMap<>();
        for (int r = 0; r < rightK.length; r++) {
            rightByKey.computeIfAbsent(rightK[r], _ -> new IntList()).add(r);
        }
        final boolean[] rightMatched = new boolean[rightK.length];
        long total = 0;
        for (int l = 0; l < leftK.length; l++) {
            final IntList list = rightByKey.get(leftK[l]);
            boolean leftMatched = false;
            if (list != null) {
                for (int i = 0, n = list.size(); i < n; i++) {
                    final int r = list.getQuick(i);
                    final boolean pass = switch (residualMode) {
                        case 0 -> true;
                        case 1 -> rightV[r] % 3 != leftId[l] % 3;
                        case 2 -> rightV[r] >= leftId[l];
                        default -> throw new AssertionError();
                    };
                    if (pass) {
                        total++;
                        leftMatched = true;
                        rightMatched[r] = true;
                    }
                }
            }
            if (!leftMatched && (kind == 1 || kind == 3)) {
                total++;
            }
        }
        if (kind == 2 || kind == 3) {
            for (boolean m : rightMatched) {
                if (!m) {
                    total++;
                }
            }
        }
        return "count\n" + total + "\n";
    }

    private static String formatDouble(double v) {
        if (!Numbers.isFinite(v)) {
            return "null";
        }
        final StringSink sink = new StringSink();
        sink.put(v);
        return sink.toString();
    }

    private static String formatIpv4(int ip) {
        if (ip == Numbers.IPv4_NULL) {
            return "";
        }
        final StringSink sink = new StringSink();
        Numbers.intToIPv4Sink(sink, ip);
        return sink.toString();
    }

    private static String formatTimestamp(long micros) {
        if (micros == Numbers.LONG_NULL) {
            return "";
        }
        final StringSink sink = new StringSink();
        ColumnType.getTimestampDriver(ColumnType.TIMESTAMP_MICRO).append(sink, micros);
        return sink.toString();
    }

    private static String formatTimestampNs(long nanos) {
        if (nanos == Numbers.LONG_NULL) {
            return "";
        }
        final StringSink sink = new StringSink();
        ColumnType.getTimestampDriver(ColumnType.TIMESTAMP_NANO).append(sink, nanos);
        return sink.toString();
    }

    private static int[][] horizonJoinMatches(long[] mTs, @Nullable Object[] mKeys, long[] sTs, @Nullable Object[] sKeys, long[] offsets) {
        final int[][] matches = new int[mTs.length][offsets.length];
        for (int oi = 0; oi < offsets.length; oi++) {
            final long off = offsets[oi];
            final long[] shifted = new long[mTs.length];
            for (int i = 0; i < mTs.length; i++) {
                shifted[i] = mTs[i] + off;
            }
            final int[] col = asofJoinMatches(shifted, mKeys, sTs, sKeys, false, -1);
            for (int i = 0; i < mTs.length; i++) {
                matches[i][oi] = col[i];
            }
        }
        return matches;
    }

    private static String lpad(String s, int len, char pad) {
        if (s.length() >= len) {
            return s.substring(0, len);
        }
        final StringBuilder sb = new StringBuilder(len);
        for (int i = s.length(); i < len; i++) {
            sb.append(pad);
        }
        sb.append(s);
        return sb.toString();
    }

    private static String cachedIntGroupsWindowExpected(int keyIdx, int idLo, int idHi, boolean filterMod5Ne1) {
        final Map<Integer, long[]> stats = new HashMap<>();
        final IntList rowIds = new IntList();
        final IntList rowKeys = new IntList();
        for (int x = idLo; x <= idHi; x++) {
            if (filterMod5Ne1 && x % 5 == 1) {
                continue;
            }
            final int key = switch (keyIdx) {
                case 0 -> {
                    final int m = x % 64;
                    yield m < 56 ? Numbers.INT_NULL : m == 56 ? -1_048_576 : m == 57 ? 64 : m == 58 ? -128 : (x % 7 - 3);
                }
                case 1 -> x * 1_024;
                case 2 -> x % 16 - 8;
                case 3 -> x <= 8_192 ? (x % 16) : ((x % 2) * 64);
                default -> throw new AssertionError();
            };
            rowIds.add(x);
            rowKeys.add(key);
            final long[] st = stats.computeIfAbsent(key, _ -> new long[2]);
            if (x % 11 != 0) {
                st[0] += x;
                st[1]++;
            }
        }
        final StringBuilder sb = new StringBuilder("id\tavg\n");
        for (int i = 0, n = rowIds.size(); i < n; i++) {
            final long[] st = stats.get(rowKeys.getQuick(i));
            sb.append(rowIds.getQuick(i)).append('\t')
                    .append(st[1] == 0 ? "null" : formatDouble((double) st[0] / st[1])).append('\n');
        }
        return sb.toString();
    }

    private static String orderedNumericGroupsExpected(boolean isLongKey, long lo, boolean filterMod7) {
        final Map<Long, long[]> map = new HashMap<>();
        for (long x = Math.max(1L, lo); x <= 131_101L; x++) {
            if (filterMod7 && x % 7 == 2) {
                continue;
            }
            final long r = x <= 24_576 ? (x % 4_096) : x <= 49_152 ? ((x * 7_919L) % 4_096) : ((x * 7_993L) % 8_192);
            final int k = r == 0 ? -182_960 : r == 1 ? -139_407 : r == 2 ? Numbers.INT_NULL : (int) (r - 2_000);
            final long key;
            if (!isLongKey) {
                key = k;
            } else if (k == 13) {
                key = 4_294_967_309L;
            } else if (k == -13) {
                key = -4_294_967_309L;
            } else if (k == Numbers.INT_NULL) {
                key = Numbers.LONG_NULL;
            } else {
                key = k;
            }
            // [count, sumN, hasD, countE16Signed, countE16Abs, sumSmall]
            final long[] st = map.computeIfAbsent(key, _ -> new long[6]);
            st[0]++;
            st[1] += x % 10;
            if (x % 19 != 0) {
                st[2] = 1;
                if (x % 11 == 0) {
                    st[3]++;
                    st[4]++;
                } else if (x % 13 == 0) {
                    st[3]--;
                    st[4]++;
                } else {
                    st[5] += x % 17;
                }
            }
        }
        final BigDecimal e16 = BigDecimal.valueOf(10_000_000_000_000_000L);
        final StringBuilder sb = new StringBuilder(isLongKey ? "l" : "k").append("\tsum\tcount\tsum1\tsum2\n");
        for (Map.Entry<Long, long[]> e : map.entrySet()) {
            final long key = e.getKey();
            final boolean isKeyNull = isLongKey ? key == Numbers.LONG_NULL : (int) key == Numbers.INT_NULL;
            final long[] st = e.getValue();
            sb.append(isKeyNull ? "null" : Long.toString(key)).append('\t');
            if (st[2] == 0) {
                sb.append("null\t").append(st[0]).append('\t').append(st[1]).append("\tnull\n");
            } else {
                final double sumD = BigDecimal.valueOf(st[3]).multiply(e16).add(BigDecimal.valueOf(st[5])).doubleValue();
                final double absD = BigDecimal.valueOf(st[4]).multiply(e16).add(BigDecimal.valueOf(st[5])).doubleValue();
                sb.append(formatDouble(sumD)).append('\t').append(st[0]).append('\t').append(st[1]).append('\t').append(formatDouble(absD)).append('\n');
            }
        }
        return sb.toString();
    }

    private static String outerResidualJoinC(int[][] aRows, int[][] bRows, int[][] cRows, String kind, int residualIdx) {
        final List<int[]> ab = new ArrayList<>();
        final boolean[] bMatched = new boolean[bRows.length];
        for (int[] a : aRows) {
            boolean aMatched = false;
            for (int bi = 0; bi < bRows.length; bi++) {
                final int[] b = bRows[bi];
                final boolean pass = switch (residualIdx) {
                    case 0 -> b[1] > 1;
                    case 1 -> a[1] > 1;
                    case 2 -> a[1] > 1 && b[1] > 1;
                    case 3 -> b[1] > a[1];
                    case 4 -> a[1] > 1 || a[0] == 2;
                    case 5 -> b[1] == 0 || a[1] == 3;
                    default -> throw new AssertionError();
                };
                if (pass) {
                    ab.add(new int[]{a[0], a[2], b[0], b[2]});
                    aMatched = true;
                    bMatched[bi] = true;
                }
            }
            if (!aMatched && ("LEFT".equals(kind) || "FULL".equals(kind))) {
                ab.add(new int[]{a[0], a[2], Numbers.INT_NULL, Numbers.INT_NULL});
            }
        }
        if ("RIGHT".equals(kind) || "FULL".equals(kind)) {
            for (int bi = 0; bi < bRows.length; bi++) {
                if (!bMatched[bi]) {
                    ab.add(new int[]{Numbers.INT_NULL, Numbers.INT_NULL, bRows[bi][0], bRows[bi][2]});
                }
            }
        }
        final StringBuilder sb = new StringBuilder("id\tid1\tid2\n");
        for (int[] row : ab) {
            for (int[] c : cRows) {
                if (row[1] == c[1] && row[3] == c[1]) {
                    sb.append(row[0] == Numbers.INT_NULL ? "null" : Integer.toString(row[0])).append('\t')
                            .append(row[2] == Numbers.INT_NULL ? "null" : Integer.toString(row[2])).append('\t')
                            .append(c[0]).append('\n');
                }
            }
        }
        return sb.toString();
    }

    private static long parseMicros(String iso) {
        try {
            return ColumnType.getTimestampDriver(ColumnType.TIMESTAMP_MICRO).parseFloorLiteral(iso);
        } catch (NumericException e) {
            throw new AssertionError(e);
        }
    }

    private static String rpad(String s, int len, char pad) {
        if (s.length() >= len) {
            return s.substring(s.length() - len);
        }
        final StringBuilder sb = new StringBuilder(len);
        sb.append(s);
        for (int i = s.length(); i < len; i++) {
            sb.append(pad);
        }
        return sb.toString();
    }

    private static String segmentFrameLookupAsofExpected(int mStart, int mEnd) {
        final StringBuilder sb = new StringBuilder((mEnd - mStart + 2) * 16);
        sb.append("id\tid1\n");
        for (int i = mStart; i <= mEnd; i++) {
            final long qMax = Math.min(1_000_000L, 10L * i + 41L);
            final long k = (i * 7L) % 5_000L;
            final long rem = qMax % 5_000L;
            final long qId = qMax - ((rem - k + 5_000L) % 5_000L);
            sb.append(i).append('\t');
            if (qId >= 1) {
                sb.append(qId);
            } else {
                sb.append("null");
            }
            sb.append('\n');
        }
        return sb.toString();
    }

    private static String segmentFrameLookupHorizonExpected(long[] offsetsMicros) {
        final StringBuilder sb = new StringBuilder(100_000 * offsetsMicros.length * 24);
        sb.append("id\toffset\tid1\n");
        for (int i = 1; i <= 100_000; i++) {
            final long k = (i * 7L) % 5_000L;
            for (long off : offsetsMicros) {
                final long qMax = Math.min(1_000_000L, 10L * i + 41L + off / 100_000L);
                sb.append(i).append('\t').append(off).append('\t');
                if (qMax < 1) {
                    sb.append("null\n");
                } else {
                    final long rem = qMax % 5_000L;
                    final long qId = qMax - ((rem - k + 5_000L) % 5_000L);
                    sb.append(qId >= 1 ? Long.toString(qId) : "null").append('\n');
                }
            }
        }
        return sb.toString();
    }

    private static List<int[]> spliceJoinPairs(long[] mTs, @Nullable Object[] mKeys, long[] sTs, @Nullable Object[] sKeys) {
        final List<int[]> out = new ArrayList<>(mTs.length + sTs.length);
        final HashMap<Object, Integer> masterLatest = new HashMap<>();
        final HashMap<Object, Integer> slaveLatest = new HashMap<>();
        final List<Object> pendingKeys = new ArrayList<>();
        final IntList pendingMasterIdx = new IntList();
        int m = 0;
        int s = 0;
        while (m < mTs.length || s < sTs.length) {
            final int order = s == sTs.length ? -1 : m == mTs.length ? 1 : Long.compare(mTs[m], sTs[s]);
            if (order < 0) {
                final Object mk = mKeys == null ? NULL_KEY : mKeys[m];
                final Integer partner = slaveLatest.get(mk);
                masterLatest.put(mk, m);
                out.add(new int[]{m, partner != null ? partner : -1});
                m++;
                continue;
            }
            if (order > 0) {
                final Object sk = sKeys == null ? NULL_KEY : sKeys[s];
                final Integer partner = masterLatest.get(sk);
                slaveLatest.put(sk, s);
                out.add(new int[]{partner != null ? partner : -1, s});
                s++;
                continue;
            }
            final long groupTs = mTs[m];
            pendingKeys.clear();
            pendingMasterIdx.clear();
            while (m < mTs.length && mTs[m] == groupTs && s < sTs.length && sTs[s] == groupTs) {
                final Object sk = sKeys == null ? NULL_KEY : sKeys[s];
                int matchedPending = -1;
                for (int p = 0, pn = pendingMasterIdx.size(); p < pn; p++) {
                    if (pendingMasterIdx.getQuick(p) >= 0 && Objects.equals(pendingKeys.get(p), sk)) {
                        matchedPending = p;
                        break;
                    }
                }
                if (matchedPending >= 0) {
                    final int mIdx = pendingMasterIdx.getQuick(matchedPending);
                    pendingMasterIdx.setQuick(matchedPending, -1);
                    slaveLatest.put(sk, s);
                    out.add(new int[]{mIdx, s});
                    s++;
                    continue;
                }
                final Object mk = mKeys == null ? NULL_KEY : mKeys[m];
                masterLatest.put(mk, m);
                if (Objects.equals(mk, sk)) {
                    slaveLatest.put(sk, s);
                    out.add(new int[]{m, s});
                    m++;
                    s++;
                } else {
                    pendingKeys.add(mk);
                    pendingMasterIdx.add(m);
                    m++;
                }
            }
            while (s < sTs.length && sTs[s] == groupTs) {
                final Object sk = sKeys == null ? NULL_KEY : sKeys[s];
                int matchedPending = -1;
                for (int p = 0, pn = pendingMasterIdx.size(); p < pn; p++) {
                    if (pendingMasterIdx.getQuick(p) >= 0 && Objects.equals(pendingKeys.get(p), sk)) {
                        matchedPending = p;
                        break;
                    }
                }
                if (matchedPending >= 0) {
                    final int mIdx = pendingMasterIdx.getQuick(matchedPending);
                    pendingMasterIdx.setQuick(matchedPending, -1);
                    slaveLatest.put(sk, s);
                    out.add(new int[]{mIdx, s});
                } else {
                    final Integer partner = masterLatest.get(sk);
                    slaveLatest.put(sk, s);
                    out.add(new int[]{partner != null ? partner : -1, s});
                }
                s++;
            }
            for (int p = 0, pn = pendingMasterIdx.size(); p < pn; p++) {
                final int mIdx = pendingMasterIdx.getQuick(p);
                if (mIdx >= 0) {
                    final Integer partner = slaveLatest.get(pendingKeys.get(p));
                    out.add(new int[]{mIdx, partner != null ? partner : -1});
                }
            }
            while (m < mTs.length && mTs[m] == groupTs) {
                final Object mk = mKeys == null ? NULL_KEY : mKeys[m];
                final Integer partner = slaveLatest.get(mk);
                masterLatest.put(mk, m);
                out.add(new int[]{m, partner != null ? partner : -1});
                m++;
            }
        }
        return out;
    }

    private void assertBatchFails(String sql, String message) throws Exception {
        withQueryEngine(QueryEngine.BATCH, () -> {
            final String err = failure(sql);
            TestUtils.assertContains(err, message);
        });
    }

    private void assertBatchJoinOrder(String sql, String expected, boolean isFullFat) throws Exception {
        assertBatchJoinOrder(sql, expected, isFullFat, null);
    }

    private void assertBatchJoinOrder(String sql, String expected, boolean isFullFat, @Nullable String limitPool) throws Exception {
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            compiler.setFullFatJoins(isFullFat);
            final String batchSql = sql.contains("row_number")
                    ? "SELECT i, count(y) c, sum(y) ys, sum(n) ns FROM (" + sql + ") ORDER BY i"
                    : sql;
            final String expectedRows;
            if (sql.contains("row_number")) {
                final TreeMap<Integer, long[]> agg = new TreeMap<>();
                final String[] lines = expected.split("\n");
                for (int r = 1; r < lines.length; r++) {
                    if (lines[r].isEmpty()) {
                        continue;
                    }
                    final String[] cells = lines[r].split("\t");
                    final int i = Integer.parseInt(cells[0]);
                    final long[] a = agg.computeIfAbsent(i, _ -> new long[]{0, 0, 0});
                    if (!"null".equals(cells[1])) {
                        a[0]++;
                        a[1] += Long.parseLong(cells[1]);
                    }
                    a[2] += Long.parseLong(cells[2]);
                }
                final StringBuilder sb = new StringBuilder("i\tc\tys\tns\n");
                for (Map.Entry<Integer, long[]> e : agg.entrySet()) {
                    final long[] a = e.getValue();
                    sb.append(e.getKey()).append('\t').append(a[0]).append('\t')
                            .append(a[0] == 0 ? "null" : Long.toString(a[1])).append('\t').append(a[2]).append('\n');
                }
                expectedRows = sb.toString();
            } else {
                expectedRows = expected;
            }
            final String actual = printRows(compiler, sqlExecutionContext, batchSql, QueryEngine.BATCH);
            if (batchSql.contains("ORDER BY a.ts")) {
                TestUtils.assertEquals(sql, sortedRows(expectedRows), sortedRows(actual));
                TestUtils.assertEquals(sql, expectedRows.replaceAll("\t.*", ""), actual.replaceAll("\t.*", ""));
            } else if (limitPool != null) {
                final int expectedDataRows = (int) expectedRows.lines().count() - 1;
                assertBatchLimitFromPool(sql, limitPool, expectedDataRows, actual);
            } else if (hasMatchOrder(batchSql)) {
                TestUtils.assertEquals(sql, expectedRows, actual);
            } else {
                TestUtils.assertEquals(sql, sortedRows(expectedRows), sortedRows(actual));
            }
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            assertQuery(batchSql).noRandomAccess().fullFatJoins(isFullFat).returns(actual);
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    private void assertBatchJoinUnordered(String sql, String expected, @Nullable String timestamp) throws Exception {
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        final StringSink actual = new StringSink();
        try (
                RecordCursorFactory batch = select(sql);
                RecordCursor cursor = batch.getCursor(sqlExecutionContext)
        ) {
            CursorPrinter.println(cursor, batch.getMetadata(), actual, true, false);
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
        TestUtils.assertEquals(sql, sortedRows(expected), sortedRows(actual));
        assertBatch(sql, actual.toString(), timestamp);
    }

    private void assertBatchNumericUnordered(String sql, String expected) throws Exception {
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        final StringSink actual = new StringSink();
        try (
                RecordCursorFactory batch = select(sql);
                RecordCursor cursor = batch.getCursor(sqlExecutionContext)
        ) {
            CursorPrinter.println(cursor, batch.getMetadata(), actual, true, false);
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
        assertWithinNumericRule(sortedRows(expected), sortedRows(actual));
        assertBatch(sql, actual.toString(), null);
    }

    private static final class TableData {
        final Map<String, Integer> colIndex = new HashMap<>();
        final String[] colNames;
        final int[] colTypes;
        final boolean[][] isNull;
        final String[][] printed;
        final int rowCount;
        final Object[][] values;

        private TableData(String[] colNames, int[] colTypes, List<String[]> printedRows, List<boolean[]> nullRows, List<Object[]> valueRows) {
            this.colNames = colNames;
            this.colTypes = colTypes;
            for (int c = 0; c < colNames.length; c++) {
                colIndex.put(colNames[c], c);
            }
            this.rowCount = printedRows.size();
            this.printed = printedRows.toArray(new String[0][]);
            this.isNull = nullRows.toArray(new boolean[0][]);
            this.values = valueRows.toArray(new Object[0][]);
        }

        static String nullPrinted(int colType) {
            return switch (ColumnType.tagOf(colType)) {
                case ColumnType.BOOLEAN -> "false";
                case ColumnType.BYTE, ColumnType.SHORT -> "0";
                case ColumnType.INT, ColumnType.LONG, ColumnType.FLOAT, ColumnType.DOUBLE, ColumnType.ARRAY -> "null";
                default -> "";
            };
        }

        static TableData read(CairoEngine engine, String tableName) {
            try (TableReader reader = engine.getReader(tableName)) {
                final TableReaderMetadata metadata = reader.getMetadata();
                final int cols = metadata.getColumnCount();
                final String[] names = new String[cols];
                final int[] types = new int[cols];
                for (int c = 0; c < cols; c++) {
                    names[c] = metadata.getColumnName(c);
                    types[c] = metadata.getColumnType(c);
                }
                final List<String[]> pRows = new ArrayList<>();
                final List<boolean[]> nRows = new ArrayList<>();
                final List<Object[]> vRows = new ArrayList<>();
                final StringSink sink = new StringSink();
                final Decimal128 d128 = new Decimal128();
                final Decimal256 d256 = new Decimal256();
                final TestTableReaderRecordCursor cursor = new TestTableReaderRecordCursor().of(reader);
                final Record rec = cursor.getRecord();
                while (cursor.hasNext()) {
                    final String[] pr = new String[cols];
                    final boolean[] nr = new boolean[cols];
                    final Object[] vr = new Object[cols];
                    for (int c = 0; c < cols; c++) {
                        sink.clear();
                        CursorPrinter.printColumn(rec, metadata, c, sink);
                        pr[c] = sink.toString();
                        final int type = types[c];
                        switch (ColumnType.tagOf(type)) {
                            case ColumnType.BOOLEAN -> vr[c] = rec.getBool(c);
                            case ColumnType.BYTE -> vr[c] = rec.getByte(c);
                            case ColumnType.SHORT -> vr[c] = rec.getShort(c);
                            case ColumnType.CHAR -> {
                                final char ch = rec.getChar(c);
                                nr[c] = ch == 0;
                                vr[c] = ch;
                            }
                            case ColumnType.INT -> {
                                final int v = rec.getInt(c);
                                nr[c] = v == Numbers.INT_NULL;
                                vr[c] = v;
                            }
                            case ColumnType.IPv4 -> {
                                final int v = rec.getIPv4(c);
                                nr[c] = v == Numbers.IPv4_NULL;
                                vr[c] = v;
                            }
                            case ColumnType.FLOAT -> {
                                final float v = rec.getFloat(c);
                                nr[c] = Float.isNaN(v);
                                vr[c] = v;
                            }
                            case ColumnType.LONG, ColumnType.DATE, ColumnType.TIMESTAMP -> {
                                final long v = rec.getLong(c);
                                nr[c] = v == Numbers.LONG_NULL;
                                vr[c] = v;
                            }
                            case ColumnType.DOUBLE -> {
                                final double v = rec.getDouble(c);
                                nr[c] = Double.isNaN(v);
                                vr[c] = v;
                            }
                            case ColumnType.GEOBYTE -> nr[c] = rec.getGeoByte(c) == GeoHashes.BYTE_NULL;
                            case ColumnType.GEOSHORT -> nr[c] = rec.getGeoShort(c) == GeoHashes.SHORT_NULL;
                            case ColumnType.GEOINT -> nr[c] = rec.getGeoInt(c) == GeoHashes.INT_NULL;
                            case ColumnType.GEOLONG -> nr[c] = rec.getGeoLong(c) == GeoHashes.NULL;
                            case ColumnType.DECIMAL8 -> nr[c] = rec.getDecimal8(c) == Decimals.DECIMAL8_NULL;
                            case ColumnType.DECIMAL16 -> nr[c] = rec.getDecimal16(c) == Decimals.DECIMAL16_NULL;
                            case ColumnType.DECIMAL32 -> nr[c] = rec.getDecimal32(c) == Decimals.DECIMAL32_NULL;
                            case ColumnType.DECIMAL64 -> nr[c] = rec.getDecimal64(c) == Decimals.DECIMAL64_NULL;
                            case ColumnType.DECIMAL128 -> {
                                rec.getDecimal128(c, d128);
                                nr[c] = d128.isNull();
                            }
                            case ColumnType.DECIMAL256 -> {
                                rec.getDecimal256(c, d256);
                                nr[c] = d256.isNull();
                            }
                            case ColumnType.UUID, ColumnType.LONG128 ->
                                    nr[c] = Uuid.isNull(rec.getLong128Lo(c), rec.getLong128Hi(c));
                            case ColumnType.LONG256 -> {
                                final Long256 l256 = rec.getLong256A(c);
                                nr[c] = Long256Impl.isNull(l256);
                            }
                            case ColumnType.STRING -> nr[c] = rec.getStrA(c) == null;
                            case ColumnType.VARCHAR -> nr[c] = rec.getVarcharA(c) == null;
                            case ColumnType.SYMBOL -> nr[c] = rec.getSymA(c) == null;
                            case ColumnType.BINARY -> nr[c] = rec.getBin(c) == null;
                            case ColumnType.ARRAY -> nr[c] = rec.getArray(c, type).isNull();
                            default -> {
                            }
                        }
                    }
                    pRows.add(pr);
                    nRows.add(nr);
                    vRows.add(vr);
                }
                return new TableData(names, types, pRows, nRows, vRows);
            }
        }

        int col(String name) {
            return colIndex.get(name);
        }

        boolean getBool(int row, int col) {
            return (Boolean) values[row][col];
        }

        @Nullable BigDecimal getDecimal(int row, int col) {
            return isNull[row][col] ? null : new BigDecimal(printed[row][col]);
        }

        double getDouble(int row, int col) {
            return (Double) values[row][col];
        }

        float getFloat(int row, int col) {
            return (Float) values[row][col];
        }

        int getInt(int row, int col) {
            return (Integer) values[row][col];
        }

        long getLong(int row, int col) {
            return (Long) values[row][col];
        }

        short getShort(int row, int col) {
            return (Short) values[row][col];
        }

        @Nullable String getStr(int row, int col) {
            return isNull[row][col] ? null : printed[row][col];
        }

        Object joinKey(int row, int col) {
            if (isNull[row][col]) {
                return NULL_KEY;
            }
            return switch (ColumnType.tagOf(colTypes[col])) {
                case ColumnType.DOUBLE -> {
                    final double d = getDouble(row, col);
                    yield d == 0.0 ? 0.0 : d;
                }
                case ColumnType.FLOAT -> {
                    final float f = getFloat(row, col);
                    yield f == 0.0f ? 0.0f : f;
                }
                default -> printed[row][col];
            };
        }

        String printRow(int row) {
            return String.join("\t", printed[row]);
        }
    }
}
