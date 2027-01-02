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
import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.VirtualRecord;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryCacheBuilder;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.FunctionParser;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.griffin.engine.groupby.GroupByAllocator;
import io.questdb.griffin.engine.groupby.GroupByAllocatorFactory;
import io.questdb.griffin.engine.groupby.SimpleMapValue;
import io.questdb.griffin.model.QueryModel;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.Rosti;
import io.questdb.std.Unsafe;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.BindVarTuple;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;
import java.util.Locale;
import java.util.TreeMap;
import java.util.TreeSet;

public class GroupByTest extends AbstractCairoTest {

    public static void createHavingTable() throws SqlException {
        execute("CREATE TABLE t (sym SYMBOL, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO t VALUES
                ('a', 1, '2024-01-01T00:00:00Z'),
                ('a', 2, '2024-01-01T01:00:00Z'),
                ('b', 5, '2024-01-01T02:00:00Z'),
                ('c', null, '2024-01-01T03:00:00Z'),
                ('b', 7, '2024-01-02T04:00:00Z'),
                (null, 3, '2024-01-02T05:00:00Z')
                """);
    }

    @Test
    public void testAggregateFilterSyntaxAndContexts() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE af (k SYMBOL, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO af VALUES
                    ('a', 1, '2024-01-01T00:00:00'), ('a', -2, '2024-01-01T01:00:00'), ('a', 3, '2024-01-01T02:00:00'),
                    ('b', NULL, '2024-01-01T03:00:00'), ('b', -5, '2024-01-02T00:00:00'), ('c', 6, '2024-01-02T01:00:00')
                    """);
            // rejected input: each position points at the offending token
            final String[][] rejected = {
                    {"SELECT count(*) FILTER (x > 0) FROM af", "x > 0", "'where' expected"},
                    {"SELECT count(*) FILTER (WHERE) FROM af", ") FROM", "filter condition expected"},
                    {"SELECT count(*) FILTER (WHERE x > 0 FROM af", "FROM", "')' expected"},
                    {"SELECT abs(x) FILTER (WHERE x > 0) FROM af", "abs", "FILTER requires an aggregate function"},
                    {"SELECT sum(x) FILTER (WHERE x) FROM af", "x) FROM", "boolean filter condition expected"},
                    {"SELECT count(*) FILTER (WHERE count(*) > 1) FROM af", "count(*) > 1", "Aggregate function cannot be passed as an argument"},
                    {"SELECT x FROM af WHERE count(*) FILTER (WHERE x > 0) > 1", "count(*) FILTER", "Aggregate function cannot be passed as an argument"}
            };
            for (String[] r : rejected) {
                assertException(r[0], r[0].indexOf(r[1]), r[2]);
            }
            // letter case, comments and nesting
            final String[] accepted = {
                    "SELECT count(*) FILTER (WHERE x > 0) c FROM af",
                    "SELECT COUNT(*) Filter (Where x > 0) c FROM af",
                    "SELECT count(*) /* a */ filter /* b */ ( /* c */ where /* d */ x > 0) c FROM af",
                    "SELECT count(*) FILTER (WHERE ((x > 0) AND (x < 100 OR x IS NULL))) c FROM af",
                    "SELECT (count(*) FILTER (WHERE x > 0) + 0) c FROM af"
            };
            for (String sql : accepted) {
                assertQuery(sql).noLeakCheck().inferRandomAccess().sizeMayVary().returns("c\n3\n");
            }
            // keyed and not keyed, serial and parallel, and SAMPLE BY
            for (int i = 0; i < 2; i++) {
                sqlExecutionContext.setParallelGroupByEnabled(i == 0);
                assertQuery("SELECT k, count(*) FILTER (WHERE x > 0) p, sum(x) FILTER (WHERE x < 0) n, count(*) c FROM af ORDER BY k")
                        .noLeakCheck()
                        .expectSize()
                        .returns("k\tp\tn\tc\na\t2\t-2\t3\nb\t0\t-5\t2\nc\t1\tnull\t1\n");
                assertQuery("SELECT count(*) FILTER (WHERE x > 0) p, sum(x) FILTER (WHERE x < 0) n, max(x) FILTER (WHERE x > 100) m FROM af")
                        .noLeakCheck()
                        .inferRandomAccess()
                        .sizeMayVary()
                        .returns("p\tn\tm\n3\t-7\tnull\n");
                assertQuery("SELECT ts, count(*) FILTER (WHERE x > 0) p, sum(x) FILTER (WHERE x < 0) n FROM af SAMPLE BY 1d")
                        .noLeakCheck()
                        .timestamp("ts")
                        .inferRandomAccess()
                        .sizeMayVary()
                        .returns("ts\tp\tn\n2024-01-01T00:00:00.000000Z\t2\t-2\n2024-01-02T00:00:00.000000Z\t1\t-5\n");
            }
        });
    }

    @Test
    public void testAggregateFilterWithWindowFunctions() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE af (k SYMBOL, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO af VALUES
                    ('a', 1, '2024-01-01T00:00:00'), ('a', -2, '2024-01-01T01:00:00'), ('a', 3, '2024-01-01T02:00:00'),
                    ('b', NULL, '2024-01-01T03:00:00'), ('b', -5, '2024-01-02T00:00:00'), ('c', 6, '2024-01-02T01:00:00')
                    """);
            // PostgreSQL accepts FILTER on a window aggregate, the window functions here take no filter
            final String[][] rejected = {
                    {"SELECT count(*) FILTER (WHERE x > 0) OVER () FROM af", "OVER", "FILTER is not supported for window functions"},
                    {"SELECT sum(x) FILTER (WHERE x > 0) over (PARTITION BY k) s FROM af", "over", "FILTER is not supported for window functions"},
                    {"SELECT sum(x) FILTER (WHERE x > 0) /* c */ OVER () s FROM af", "OVER", "FILTER is not supported for window functions"},
                    {"SELECT row_number() FILTER (WHERE x > 0) OVER () FROM af", "OVER", "FILTER is not supported for window functions"},
                    // as in PostgreSQL, the FILTER condition of an aggregate cannot read a window function
                    {"SELECT count(*) FILTER (WHERE row_number() OVER () > 1) FROM af", "row_number", "window functions are not allowed in FILTER"},
                    {"SELECT count(*) FILTER (WHERE x > sum(x) OVER ()) FROM af", "sum(x) OVER", "window functions are not allowed in FILTER"},
                    {"SELECT k, 1 + count(*) FILTER (WHERE x > lag(x) OVER (ORDER BY ts)) FROM af", "lag", "window functions are not allowed in FILTER"},
                    {"SELECT sum(x) FILTER (WHERE x > 0 AND rank() OVER (ORDER BY ts) > 1) FROM af", "rank", "window functions are not allowed in FILTER"},
                    {"SELECT corr(x, x) FILTER (WHERE row_number() OVER () > 1) FROM af", "row_number", "window functions are not allowed in FILTER"}
            };
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            for (QueryEngine queryEngine : QueryEngine.values()) {
                sqlExecutionContext.setQueryEngine(queryEngine);
                try {
                    for (String[] r : rejected) {
                        assertException(r[0], r[0].indexOf(r[1]), r[2]);
                    }
                    // an aggregate over a window keeps its FILTER: lag(x) is null, 1, -2, 3, null, -5, and x > 0 keeps
                    // the lags null, -2 and -5
                    assertQuery("SELECT sum(lag(x) OVER (ORDER BY ts)) FILTER (WHERE x > 0) s, count(lag(x) OVER (ORDER BY ts)) FILTER (WHERE x > 0) c FROM af")
                            .noLeakCheck()
                            .inferRandomAccess()
                            .sizeMayVary()
                            .returns("s\tc\n-7\t2\n");
                    assertQuery("SELECT k, sum(lag(x) OVER (ORDER BY ts)) FILTER (WHERE x > 0) s FROM af ORDER BY k")
                            .noLeakCheck()
                            .inferRandomAccess()
                            .sizeMayVary()
                            .returns("k\ts\na\t-2\nb\tnull\nc\t-5\n");
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testMinMaxSkipInfinityOnEveryPath() throws Exception {
        // NaN and +/-Infinity are NULL, as Numbers.isNull() defines it, so min() and max() skip them, and -0.0 is less
        // than 0.0, as Math.min() and Math.max() have it, so neither the order of the rows nor the merge order of the
        // partitions changes the result. Each key spreads its rows over the days, one partition per day: c reads 0.0
        // then -0.0 and e the reverse; d starts with +Infinity and f ends with -Infinity. SQL folds an infinite
        // constant to NaN, so the writer stores the values.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k SYMBOL, d DOUBLE, f FLOAT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final double inf = Double.POSITIVE_INFINITY;
            final Object[][] rows = {
                    {"a", 5.0, 1}, {"b", -inf, 1}, {"c", 0.0, 1}, {"d", inf, 1},
                    {"a", -inf, 2}, {"b", inf, 2}, {"c", -0.0, 2}, {"d", 7.0, 2},
                    {"a", 3.0, 3}, {"b", Double.NaN, 3}, {"e", -0.0, 3},
                    {"a", inf, 4}, {"e", 0.0, 4}, {"f", 2.0, 4},
                    {"a", Double.NaN, 5}, {"f", -inf, 5}
            };
            try (TableWriter writer = getWriter("t")) {
                for (Object[] r : rows) {
                    final TableWriter.Row row = writer.newRow(MicrosTimestampDriver.floor("2024-01-0" + r[2]));
                    row.putSym(0, (String) r[0]);
                    row.putDouble(1, (Double) r[1]);
                    row.putFloat(2, (float) (double) (Double) r[1]);
                    row.append();
                }
                writer.commit();
            }
            final String keyed = """
                    k\tlo\thi
                    a\t3.0\t5.0
                    b\tnull\tnull
                    c\t-0.0\t0.0
                    d\t7.0\t7.0
                    e\t-0.0\t0.0
                    f\t2.0\t2.0
                    """;
            final String daily = """
                    ts\tlo\thi
                    2024-01-01T00:00:00.000000Z\t0.0\t5.0
                    2024-01-02T00:00:00.000000Z\t-0.0\t7.0
                    2024-01-03T00:00:00.000000Z\t-0.0\t3.0
                    2024-01-04T00:00:00.000000Z\t0.0\t2.0
                    2024-01-05T00:00:00.000000Z\tnull\tnull
                    """;
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            for (QueryEngine queryEngine : QueryEngine.values()) {
                sqlExecutionContext.setQueryEngine(queryEngine);
                try {
                    for (boolean isParallel : new boolean[]{true, false}) {
                        sqlExecutionContext.setParallelGroupByEnabled(isParallel);
                        for (String v : new String[]{"d", "f"}) {
                            final String[] keyedQueries = {
                                    // parallel: vectorized for DOUBLE, serial: row by row
                                    "SELECT k, min(" + v + ") lo, max(" + v + ") hi FROM t ORDER BY k",
                                    // parallel: a filter takes the hash map path, which reads the column in batches
                                    "SELECT k, min(" + v + ") lo, max(" + v + ") hi FROM t WHERE length(k) > 0 ORDER BY k",
                                    // parallel: an expression argument reads its value row by row
                                    "SELECT k, min(" + v + " * 1) lo, max(" + v + " * 1) hi FROM t ORDER BY k",
                                    "SELECT k, lo, hi FROM (SELECT ts, k, min(" + v + ") lo, max(" + v + ") hi FROM t SAMPLE BY 10d ALIGN TO FIRST OBSERVATION) ORDER BY k"
                            };
                            for (String sql : keyedQueries) {
                                assertQuery(sql).noLeakCheck().inferRandomAccess().sizeMayVary().returns(keyed);
                            }
                            for (String sql : new String[]{
                                    "SELECT min(" + v + ") lo, max(" + v + ") hi FROM t",
                                    "SELECT min(" + v + ") lo, max(" + v + ") hi FROM t WHERE length(k) > 0",
                                    "SELECT min(" + v + " * 1) lo, max(" + v + " * 1) hi FROM t"
                            }) {
                                assertQuery(sql).noLeakCheck().inferRandomAccess().sizeMayVary().returns("lo\thi\n-0.0\t7.0\n");
                            }
                            assertQuery("SELECT ts, min(" + v + ") lo, max(" + v + ") hi FROM t SAMPLE BY 1d")
                                    .noLeakCheck()
                                    .timestamp("ts")
                                    .inferRandomAccess()
                                    .sizeMayVary()
                                    .returns(daily);
                        }
                    }
                } finally {
                    sqlExecutionContext.setParallelGroupByEnabled(configuration.isSqlParallelGroupByEnabled());
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testAggregatesReturnTheirDeclaredResultOverNoRows() throws Exception {
        // A plan that skips an aggregate over an outer row without inner rows, such as a correlated LATERAL
        // aggregate, reads what the factory declares, so the declaration must be what the function computes.
        // Every registered aggregate runs over an empty table and returns the NULL of its type or zero, as it
        // declares; the ones that return something else declare UNKNOWN. A call that needs constant
        // arguments takes them after its first argument.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE e (
                        bo BOOLEAN, bt BYTE, sh SHORT, ch CHAR, i INT, l LONG, f FLOAT, d DOUBLE, s STRING, sy SYMBOL,
                        v VARCHAR, ts TIMESTAMP, dt DATE, u UUID, ip IPV4, l256 LONG256, g GEOHASH(4c), dec DECIMAL(18, 3),
                        arr DOUBLE[], bin BINARY
                    ) TIMESTAMP(ts)
                    """);
            final StringSink failures = new StringSink();
            final StringSink actual = new StringSink();
            final StringSink nullValue = new StringSink();
            final TreeSet<String> unknown = new TreeSet<>();
            final TreeSet<String> unsupported = new TreeSet<>();
            final TreeSet<String> batchNoKernel = new TreeSet<>();
            for (FunctionFactory factory : new FunctionFactoryCacheBuilder().scan(null).build()) {
                if (!factory.isGroupBy()) {
                    continue;
                }
                final FunctionFactoryDescriptor descriptor = new FunctionFactoryDescriptor(factory);
                final FunctionFactory.EmptyInputResult declared = descriptor.getEmptyInputResult();
                if (declared == FunctionFactory.EmptyInputResult.UNKNOWN) {
                    unknown.add(factory.getSignature());
                }
                String sql = emptyInputQuery(descriptor, false);
                if (sql == null) {
                    unsupported.add(factory.getSignature());
                    continue;
                }
                int type;
                try (RecordCursorFactory cursorFactory = select(sql)) {
                    type = cursorFactory.getMetadata().getColumnType(0);
                } catch (SqlException | CairoException | ImplicitCastException ex) {
                    sql = emptyInputQuery(descriptor, true);
                    try (RecordCursorFactory cursorFactory = select(sql)) {
                        type = cursorFactory.getMetadata().getColumnType(0);
                    } catch (SqlException | CairoException | ImplicitCastException retry) {
                        if (sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH
                                && retry.getFlyweightMessage().toString().contains("the batch engine has no kernel for the aggregate function")) {
                            // Test-only LEGACY Java aggregate factories have no BATCH kernel; verify below that no production aggregate is missing one.
                            batchNoKernel.add(factory.getSignature());
                            continue;
                        }
                        throw new AssertionError(sql, retry);
                    }
                }
                actual.clear();
                printSql(sql, actual);
                nullValue.clear();
                printSql("SELECT CAST(NULL AS " + ColumnType.nameOf(type) + ") r", nullValue);
                final boolean isNull = Chars.equals(actual, nullValue);
                final boolean isZero = Chars.equals(actual, "r\n0\n");
                final boolean isDeclared = switch (declared) {
                    case NULL -> isNull;
                    case ZERO -> isZero;
                    case UNKNOWN -> true;
                };
                if (!isDeclared) {
                    failures.put(factory.getSignature()).put(" declares ").put(declared.name()).put(" but returns ")
                            .put(actual.toString().substring(2).trim()).put('\n');
                }
            }
            TestUtils.assertEquals("", failures);
            // the test factories stand for aggregates that do not declare what they return
            Assert.assertEquals(
                    "[grouping(V), grouping_id(V), haversine_dist_deg(DDN), isOrdered(L), isOrdered(X), sum_t(D), sum_t(S), sumx(DS)]",
                    unknown.toString()
            );
            Assert.assertEquals("[grouping(V), grouping_id(V)]", unsupported.toString());
            if (sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH) {
                // Only the test-only sum_t(S) aggregate lacks a BATCH kernel; all production aggregates have one.
                Assert.assertEquals("[sum_t(S)]", batchNoKernel.toString());
            }
        });
    }

    @Test
    public void testAggregatesDeclareHowTheyReadTheirArguments() throws Exception {
        // A wait in a computed argument interrupts the update of its aggregate. The batch engine repeats the update,
        // the arguments it computed before the wait memoized, which leaves the state right only when the update reads
        // its arguments before it changes the state; and it may compute an argument ahead of the updates only when
        // every update reads it. Every registered aggregate updates two groups over rows of each argument type, with
        // row ids out of order, through computeFirst, computeNext and recomputeFirst, its computed arguments counting
        // their reads. A factory declares isArgumentReadForEveryRow() when every update of every aggregate it builds
        // reads every computed argument, and an aggregate declares isRestartable() when an update interrupted at any
        // read and then repeated leaves the groups as an uninterrupted run leaves them. Every aggregate is restartable,
        // so that a wait in its arguments suspends the query rather than waiting in place.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE e AS (
                        SELECT rnd_boolean() bo, rnd_byte(-3, 3) bt, rnd_short(-3, 3) sh, rnd_char() ch, rnd_int(-3, 3, 4) i,
                            rnd_long(-3, 3, 4) l, rnd_float(4) f, rnd_double(4) d, rnd_str(1, 2, 4) s, rnd_symbol(3, 1, 1, 4) sy,
                            rnd_varchar(1, 2, 4) v, timestamp_sequence(0, 1_000_000) ts, timestamp_sequence(0, 1_000_000)::TIMESTAMP_NS tn,
                            rnd_date() dt, rnd_uuid4() u, rnd_ipv4('10.0.0.0/30', 4) ip, rnd_long256() l256,
                            rnd_geohash(5) g1, rnd_geohash(15) g2, rnd_geohash(30) g4, rnd_geohash(60) g8,
                            rnd_decimal(2, 1, 4) d8, rnd_decimal(4, 2, 4) d16, rnd_decimal(9, 3, 4) d32, rnd_decimal(18, 4, 4) d64,
                            rnd_decimal(38, 6, 4) d128, rnd_decimal(76, 8, 4) d256, rnd_double_array(1, 4, 3) arr, rnd_bin(1, 4, 4) bin
                        FROM long_sequence(12)
                    ) TIMESTAMP(ts)
                    """);
            final StringSink failures = new StringSink();
            final TreeSet<String> unbuilt = new TreeSet<>();
            // ArgumentReads probes Java GroupByFunction implementations using a LEGACY random-access cursor over e.
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    RecordCursorFactory table = select("e");
                    RecordCursor cursor = table.getCursor(sqlExecutionContext)
            ) {
                final ArgumentReads reads = new ArgumentReads(compiler, table.getMetadata(), cursor);
                for (FunctionFactory factory : new FunctionFactoryCacheBuilder().scan(null).build()) {
                    if (!factory.isGroupBy()) {
                        continue;
                    }
                    final FunctionFactoryDescriptor descriptor = new FunctionFactoryDescriptor(factory);
                    final Reads read = reads.check(factory, descriptor);
                    if (read == Reads.UNBUILT) {
                        unbuilt.add(factory.getSignature());
                    } else if ((read == Reads.EVERY_ROW) != descriptor.isArgumentReadForEveryRow()) {
                        failures.put(factory.getClass().getSimpleName()).put(' ').put(factory.getSignature())
                                .put(read == Reads.EVERY_ROW ? " reads" : " does not read")
                                .put(" each computed argument in every update but declares otherwise\n");
                    }
                }
                reads.restartFailures(failures);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
                TestLatchedCounterFunctionFactory.reset(null);
            }
            TestUtils.assertEquals("", failures);
            // GROUPING() and GROUPING_ID() read the keys of the grouping sets, not arguments
            Assert.assertEquals("[grouping(V), grouping_id(V)]", unbuilt.toString());
        });
    }

    @Test
    public void testAggregateArgumentDemand() throws Exception {
        assertMemoryLeak(() -> {
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                    @Override
                    public boolean onGet(Record record, int count) {
                        Assert.assertEquals(1, count);
                        return true;
                    }
                });
                TestUtils.printSql(compiler, sqlExecutionContext,
                        "select first(case when test_latched_counter() then 10 else 0 end) f from long_sequence(2)", sink);
                TestUtils.assertEquals("f\n10\n", sink);
                Assert.assertEquals(1, TestLatchedCounterFunctionFactory.getCount());

                TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                    @Override
                    public boolean onGet(Record record, int count) {
                        Assert.assertEquals(count, record.getLong(0));
                        return true;
                    }
                });
                TestUtils.printSql(compiler, sqlExecutionContext,
                        "select sum(case when test_latched_counter() then x else 0 end) s from long_sequence(3)", sink);
                TestUtils.assertEquals("s\n6\n", sink);
                Assert.assertEquals(3, TestLatchedCounterFunctionFactory.getCount());
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
            }
        });
    }

    @Test
    public void testAggregateFilter() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table agg_filter(k symbol, x int, v symbol)");
            execute("insert into agg_filter values ('a',2,'x'),('a',3,null),('a',3,'z'),('b',-1,'y')");
            assertQuery("select k, count(*) filter(where x<0) n, count(distinct x) filter(where x>2) d, " +
                    "first(v) filter(where x>2) f, last(v) filter(where x>2) l from agg_filter order by k")
                    .noLeakCheck().inferRandomAccess().sizeMayVary().returns("k\tn\td\tf\tl\na\t0\t1\t\tz\nb\t1\t0\t\t\n");
            assertQuery("select count(*) filter(where false) n, sum(x) filter(where null) s, " +
                    "count(*) filter(where true) a, sum(x) filter(where true) b from agg_filter")
                    .noLeakCheck().inferRandomAccess().sizeMayVary().returns("n\ts\ta\tb\n0\tnull\t4\t7\n");
            assertQuery("select sum((case when x<0 then 1000 else x end)::decimal(2,0)::long) " +
                    "filter(where x>0) from agg_filter").noLeakCheck().inferRandomAccess().sizeMayVary().returns("sum\n8\n");
            assertQuery("select 2*sum(x) filter(where x>0) + sum(x) filter(where x<0) n from agg_filter")
                    .noLeakCheck().inferRandomAccess().sizeMayVary().returns("n\n15\n");
            assertQuery("select string_agg(v::string, ',') filter(where x>0) s from agg_filter")
                    .noLeakCheck().inferRandomAccess().sizeMayVary().returns("s\nx,z\n");
            assertQuery("select count(*) filter from agg_filter").noLeakCheck().inferRandomAccess().sizeMayVary()
                    .returns("filter\n4\n");
            assertQuery("select sum((case when x<0 then 1000 else x end)::decimal(2,0)::long) filter(where x<0) from agg_filter")
                    .noLeakCheck().failsWith("inconvertible value");
            assertQuery("select count(*) filter(where ) from agg_filter").noLeakCheck().failsWith("filter condition expected");
            assertQuery("select count(*) filter(true) from agg_filter").noLeakCheck().failsWith("'where' expected");
            assertQuery("select grouping(k) filter(where true) from agg_filter group by grouping sets ((k), ())")
                    .noLeakCheck().failsWith("FILTER requires an aggregate function");
            assertQuery("select abs(x) filter(where true) from agg_filter").noLeakCheck().failsWith("FILTER requires an aggregate function");
            assertQuery("select sum(x) filter(where x) from agg_filter").noLeakCheck().failsWith("boolean filter condition expected");
            assertQuery("select __filtered_sum(x, false) from agg_filter").noLeakCheck().failsWith("__filtered_sum");
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                TestUtils.printSql(compiler, sqlExecutionContext, "explain select sum(x) filter(where x>0) from agg_filter", sink);
                String plan = sink.toString().toLowerCase(Locale.ROOT);
                Assert.assertTrue(plan, plan.contains("sum(") && plan.contains("filter"));
                Assert.assertFalse(plan, plan.contains("__filtered_"));
            }
        });
    }

    @Test
    public void test1GroupByWithoutAggregateFunctionsReturnsUniqueKeys() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, rnd.nextInt(4));

        assertMemoryLeak(() -> {
            execute("create table t as (" +
                    "    select 1 as l, 'a' as s " +
                    "    union all " +
                    "    select 1, 'a' )");

            String query1 = "select l, s from t group by l,s";
            assertQuery(query1)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Group By     |       |       1 |
                            |  1 | └─Table Scan | t     |       1 |
                            ---------------------------------------
                            
                              0 - keys: [l, s]
                                  values: []
                            """)
                    .assertsPlan("""
                            Async Group By workers: 1
                              keys: [l,s]
                              filter: null
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: t
                            """);
            assertQuery(query1)
                    .expectSize()
                    .noLeakCheck()
                    .returns("l\ts\n1\ta\n");

            String query2 = "select l as l1, s as s1 from t group by l,s";
            // virtual model must be used here to change aliases
            assertQuery(query2)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Projection     |       |       1 |
                            |  1 | └─Group By     |       |       1 |
                            |  2 |   └─Table Scan | t     |       1 |
                            -----------------------------------------
                            
                              0 - columns: [l AS l1, s AS s1]
                              1 - keys: [l, s]
                                  values: []
                            """)
                    .assertsPlan("""
                            SelectedRecord
                                Async Group By workers: 1
                                  keys: [l,s]
                                  filter: null
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t
                            """);
            assertQuery(query2)
                    .expectSize()
                    .noLeakCheck()
                    .returns("l1\ts1\n1\ta\n");
        });
    }

    @Test
    public void test2FailOnAggregateFunctionAliasInGroupByClause1() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t (x long, y long);");
            assertError(
                    "select x, avg(x) as agx, avg(y) from t group by agx ",
                    "[48] aggregate functions are not allowed in GROUP BY"
            );
        });
    }

    @Test
    public void test2FailOnAggregateFunctionAliasInGroupByClause2() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t (x long, y long);");
            assertError(
                    "select x, 2*avg(y) agy from t group by agy;",
                    "[39] aggregate functions are not allowed in GROUP BY"
            );
        });
    }

    @Test
    public void test2FailOnAggregateFunctionColumnIndexInGroupByClause() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t (x long, y long);");
            assertError(
                    "select x, avg(x) as agx, avg(y) from t group by 2 ",
                    "[48] aggregate functions are not allowed in GROUP BY"
            );
        });
    }

    @Test
    public void test2FailOnAggregateFunctionInGroupByClause() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t (x long, y long);");
            String query = "select x, avg(y) from t group by x, avg(x) ";
            assertError(query, "[36] aggregate functions are not allowed in GROUP BY");
        });
    }

    @Test
    public void test2FailOnExpressionWithAggFunctionNestedInFunctionInGroupByClause1() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t (x long, y long);");
            String query = "select x, avg(y) from t group by x, concat('a', 'b', 'c', first(x)) ";
            assertError(query, "[58] aggregate functions are not allowed in GROUP BY");
        });
    }

    @Test
    public void test2FailOnExpressionWithAggFunctionNestedInFunctionInGroupByClause2() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t (x long, y long);");
            String query = "select x, avg(y) from t group by x, case when x > 0 then 1 else first(x) end ";
            assertError(query, "[64] aggregate functions are not allowed in GROUP BY");
        });
    }

    @Test
    public void test2FailOnExpressionWithAggFunctionNestedInFunctionInGroupByClause3() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t (x long, y long);");
            String query = "select x, avg(y) from t group by x, strpos('123', '1' || first(x)::string)";
            assertError(query, "[57] aggregate functions are not allowed in GROUP BY");
        });
    }

    @Test
    public void test2FailOnExpressionWithAggregateFunctionInGroupByClause() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t (x long, y long);");
            String query = "select x, avg(y) from t group by x, y+avg(x) ";
            assertError(query, "[38] aggregate functions are not allowed in GROUP BY");
        });
    }

    @Test
    public void test2FailOnExpressionWithNonAggregateNonKeyColumnReference() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t (x long, y long);");
            String query = "select x, x+y from t group by x ";
            assertError(query, "[12] column must appear in GROUP BY clause or aggregate function");
        });
    }

    @Test
    public void test2FailOnNonAggregateNonKeyColumnReference() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t (x long, y long);");
            String query = "select x, y from t group by x ";
            assertError(query, "[10] column must appear in GROUP BY clause or aggregate function");
        });
    }

    @Test
    public void test2FailOnSelectAliasUsedInGroupByExpression() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t (x long, y long);");
            final String errorMessage = "[48] Invalid column: agx";

            assertError("select x, abs(x) as agx, avg(y) from t group by agx+1 ", errorMessage);
            assertError("select x, x+5    as agx, avg(y) from t group by agx+1 ", errorMessage);
            assertError("select x, avg(x)    agx, avg(y) from t group by agx+1 ", errorMessage);
        });
    }

    @Test
    public void test2FailOnWindowFunctionAliasInGroupByClause() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t (x long, y long);");
            String query = "select x, row_number() as z from t group by x, z ";
            assertError(query, "[47] window functions are not allowed in GROUP BY");
        });
    }

    @Test
    public void test2FailOnWindowFunctionColumnIndexInGroupByClause() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t (x long, y long);");
            String query = "select x, row_number() as z from t group by x, 2 ";
            assertError(query, "[47] window functions are not allowed in GROUP BY");
        });
    }

    @Test
    public void test2FailOnWindowFunctionInGroupByClause() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t (x long, y long);");
            String query = "select x, avg(y) from t group by x, row_number() ";
            assertError(query, "[36] window functions are not allowed in GROUP BY");
        });
    }

    @Test
    public void test2FailOnWindowFunctionNestedInFunctionAliasInGroupByClause1() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t (x long, y long);");
            String query = "select x, avg(y), abs(row_number() ) z from t group by x, z";
            assertError(query, "[58] window functions are not allowed in GROUP BY");
        });
    }

    @Test
    public void test2FailOnWindowFunctionNestedInFunctionAliasInGroupByClause2() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t (x long, y long);");
            String query = "select x, avg(y), case when x > 0 then 1 else row_number() over (partition by x) end as z from t group by x, z";
            assertError(query, "[109] window functions are not allowed in GROUP BY");
        });
    }

    @Test
    public void test2GroupByWithNonAggregateExpressionsOnKeyColumns1() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, rnd.nextInt(4));

        assertMemoryLeak(() -> {
            execute("create table t (x long, y long);");
            execute("insert into t values (1, 11), (1, 12);");

            String query = "select x+1, count(*) " +
                    "from t " +
                    "group by x+1 ";

            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Group By     |       |       1 |
                            |  1 | └─Table Scan | t     |       1 |
                            ---------------------------------------
                            
                              0 - keys: [x + 1 AS column]
                                  values: [count()]
                            """)
                    .assertsPlan("""
                            Async Group By workers: 1
                              keys: [column]
                              keyFunctions: [x+1]
                              values: [count(*)]
                              filter: null
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: t
                            """);

            assertQuery(query)
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            column\tcount
                            2\t2
                            """);
        });
    }

    @Test
    public void test2GroupByWithNonAggregateExpressionsOnKeyColumns2() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, rnd.nextInt(4));

        assertMemoryLeak(() -> {
            execute("create table t (x long, y long);");
            execute("insert into t values (1, 11), (1, 12);");

            String query = "select case when x < 0 then -1 when x = 0 then 0 else 1 end, count(*) " +
                    "from t " +
                    "group by case when x < 0 then -1 when x = 0 then 0 else 1 end ";

            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Group By     |       |       1 |
                            |  1 | └─Table Scan | t     |       1 |
                            ---------------------------------------
                            
                              0 - keys: [case(x < 0, -1, x = 0, 0, 1)]
                                  values: [count()]
                            """)
                    .assertsPlan("""
                            Async Group By workers: 1
                              keys: [case]
                              keyFunctions: [case([x<0,-1,x=0,0,1])]
                              values: [count(*)]
                              filter: null
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: t
                            """);

            assertQuery(query)
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            case\tcount
                            1\t2
                            """);
        });
    }

    @Test
    public void test2GroupByWithNonAggregateExpressionsOnKeyColumns3() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, rnd.nextInt(4));

        assertMemoryLeak(() -> {
            execute("create table t (x long, y long);");
            execute("insert into t values (1, 11), (1, 12);");

            String query = "select case when x+1 < 0 then -1 when x+1 = 0 then 0 else 1 end, count(*) " +
                    "from t " +
                    "group by x+1";

            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Projection     |       |       1 |
                            |  1 | └─Group By     |       |       1 |
                            |  2 |   └─Table Scan | t     |       1 |
                            -----------------------------------------
                            
                              0 - columns: [case(column < 0, -1, column = 0, 0, 1), count]
                              1 - keys: [x + 1 AS column]
                                  values: [count()]
                            """)
                    .assertsPlan("""
                            VirtualRecord
                              functions: [case([column<0,-1,column=0,0,1]),count]
                                Async Group By workers: 1
                                  keys: [column]
                                  keyFunctions: [x+1]
                                  values: [count(*)]
                                  filter: null
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t
                            """);

            assertQuery(query)
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            case\tcount
                            1\t2
                            """);
        });
    }

    @Test // expressions based on group by clause expressions should go to outer model
    public void test2GroupByWithNonAggregateExpressionsOnKeyColumns4() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t (x long, y long);");
            execute("insert into t values (1, 11), (1, 12);");

            String query = "select x, avg(y), avg(y) + min(y), x+10, avg(x), avg(x) + 10 " +
                    "from t " +
                    "group by x ";

            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Projection     |       |       1 |
                            |  1 | └─Group By     |       |       1 |
                            |  2 |   └─Table Scan | t     |       1 |
                            -----------------------------------------
                            
                              0 - columns: [x, avg, avg + min AS column, x + 10 AS column1, avg1, avg1 + 10 AS column2]
                              1 - keys: [x]
                                  values: [avg(y), min(y), avg(x) AS avg1]
                            """)
                    .assertsPlan("""
                            VirtualRecord
                              functions: [x,avg,avg+min,x+10,avg1,avg1+10]
                                Async Group By workers: 1
                                  keys: [x]
                                  values: [avg(y),min(y),avg(x)]
                                  filter: null
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t
                            """);
            assertQuery(query)
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            x\tavg\tcolumn\tcolumn1\tavg1\tcolumn2
                            1\t11.5\t22.5\t11\t1.0\t11.0
                            """);
        });
    }

    @Test
    public void test2GroupByWithNonAggregateExpressionsOnKeyColumnsAndBindVariable() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, rnd.nextInt(4));

        assertMemoryLeak(() -> {
            execute("create table t (x long, y long);");
            execute("insert into t values (1, 11), (1, 12);");

            bindVariableService.clear();
            bindVariableService.setStr("bv", "x");
            String query = "select x, avg(y), :bv " +
                    "from t " +
                    "group by x ";

            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Projection     |       |       1 |
                            |  1 | └─Group By     |       |       1 |
                            |  2 |   └─Table Scan | t     |       1 |
                            -----------------------------------------
                            
                              0 - columns: [x, avg, :bv AS :bv]
                              1 - keys: [x]
                                  values: [avg(y)]
                            """)
                    .assertsPlan("""
                            VirtualRecord
                              functions: [x,avg,:bv::string]
                                Async Group By workers: 1
                                  keys: [x]
                                  values: [avg(y)]
                                  filter: null
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t
                            """);
            assertQuery(query)
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            x\tavg\t:bv
                            1\t11.5\tx
                            """);
        });
    }

    @Test
    public void test2SuccessOnSelectWithExplicitGroupBy() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, rnd.nextInt(4));

        assertMemoryLeak(() -> {
            execute("create table t (x long, y long);");
            execute("insert into t values (1, 11), (1, 12);");
            String query = "select x*10, x+avg(y), min(y) from t group by x ";
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Projection     |       |       1 |
                            |  1 | └─Group By     |       |       1 |
                            |  2 |   └─Table Scan | t     |       1 |
                            -----------------------------------------
                            
                              0 - columns: [x * 10 AS column, x + avg AS column1, min]
                              1 - keys: [x]
                                  values: [avg(y), min(y)]
                            """)
                    .assertsPlan("""
                            VirtualRecord
                              functions: [x*10,x+avg,min]
                                Async Group By workers: 1
                                  keys: [x]
                                  values: [avg(y),min(y)]
                                  filter: null
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t
                            """);
            assertQuery(query)
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            column\tcolumn1\tmin
                            10\t12.5\t11
                            """);
        });
    }

    @Test
    public void test2SuccessOnSelectWithoutExplicitGroupBy() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, rnd.nextInt(4));

        assertMemoryLeak(() -> {
            execute("create table t (x long, y long);");
            execute("insert into t values (1, 11), (1, 12);");
            String query = "select x*10, x+avg(y), min(y) from t";
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Projection     |       |       1 |
                            |  1 | └─Group By     |       |       1 |
                            |  2 |   └─Table Scan | t     |       1 |
                            -----------------------------------------
                            
                              0 - columns: [column, x + avg AS column1, min]
                              1 - keys: [x * 10 AS column, x]
                                  values: [avg(y), min(y)]
                            """)
                    .assertsPlan("""
                            VirtualRecord
                              functions: [column,x+avg,min]
                                Async Group By workers: 1
                                  keys: [column,x]
                                  keyFunctions: [x*10]
                                  values: [avg(y),min(y)]
                                  filter: null
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t
                            """);
            assertQuery(query)
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            column\tcolumn1\tmin
                            10\t12.5\t11
                            """);
        });
    }

    @Test
    public void test3GroupByWithNonAggregateExpressionUsingAliasDefinedOnSameLevel() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, rnd.nextInt(4));

        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE weather ( \
                    timestamp TIMESTAMP, windDir INT, windSpeed INT, windGust INT,\s
                    cloudCeiling INT, skyCover SYMBOL, visMiles DOUBLE, tempF INT,\s
                    dewpF INT, rain1H DOUBLE, rain6H DOUBLE, rain24H DOUBLE, snowDepth INT) \
                    timestamp (timestamp)""");

            String query = "select  windSpeed, avg(windSpeed), avg + 10  " +
                    "from weather " +
                    "group by windSpeed " +
                    "order by windSpeed";

            assertError(query, "[35] Invalid column: avg");
        });
    }

    @Test
    public void test4GroupByWithNonAggregateExpressionUsingAliasDefinedOnSameLevel() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, rnd.nextInt(4));

        assertMemoryLeak(() -> {
            execute("create table dat as ( select cast(86400000000*(x%3) as timestamp) as date_report from long_sequence(10))");
            String query = "select ordr.date_report, count(*) " +
                    "from dat ordr " +
                    "group by ordr.date_report " +
                    "order by ordr.date_report";

            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Sort           |       |       1 |
                            |  1 | └─Group By     |       |       1 |
                            |  2 |   └─Table Scan | dat   |       1 |
                            -----------------------------------------
                            
                              0 - keys: [date_report]
                              1 - keys: [date_report]
                                  values: [count()]
                            
                            Note
                              - output ordered by date_report
                            """)
                    .assertsPlan("""
                            Encode sort light
                              keys: [date_report]
                                Async Group By workers: 1
                                  keys: [date_report]
                                  values: [count(*)]
                                  filter: null
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: dat
                            """);
            assertQuery(query)
                    .timestamp("date_report")
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            date_report\tcount
                            1970-01-01T00:00:00.000000Z\t3
                            1970-01-02T00:00:00.000000Z\t4
                            1970-01-03T00:00:00.000000Z\t3
                            """);
        });
    }

    @Test
    public void test4GroupByWithNonAggregateExpressionUsingAliasDefinedOnSameLevel2() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, rnd.nextInt(4));

        assertMemoryLeak(() -> {
            execute("create table dat as ( select cast(86400000000*(x%3) as timestamp) as date_report from long_sequence(10))");
            String query = "select ordr.date_report, count(*) " +
                    "from dat ordr " +
                    "group by date_report " + // no alias used here
                    "order by ordr.date_report";
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Sort           |       |       1 |
                            |  1 | └─Group By     |       |       1 |
                            |  2 |   └─Table Scan | dat   |       1 |
                            -----------------------------------------
                            
                              0 - keys: [date_report]
                              1 - keys: [date_report]
                                  values: [count()]
                            
                            Note
                              - output ordered by date_report
                            """)
                    .assertsPlan("""
                            Encode sort light
                              keys: [date_report]
                                Async Group By workers: 1
                                  keys: [date_report]
                                  values: [count(*)]
                                  filter: null
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: dat
                            """);
            assertQuery(query)
                    .timestamp("date_report")
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            date_report\tcount
                            1970-01-01T00:00:00.000000Z\t3
                            1970-01-02T00:00:00.000000Z\t4
                            1970-01-03T00:00:00.000000Z\t3
                            """);
        });
    }

    @Test
    public void test4GroupByWithNonAggregateExpressionUsingAliasDefinedOnSameLevel3() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, rnd.nextInt(4));

        assertMemoryLeak(() -> {
            execute("create table dat as ( select cast(86400000000*(x%3) as timestamp) as date_report from long_sequence(10))");
            String query = "select date_report, count(*) " +//date_report used with no alias
                    "from dat ordr " +
                    "group by ordr.date_report " +
                    "order by ordr.date_report";

            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Sort           |       |       1 |
                            |  1 | └─Group By     |       |       1 |
                            |  2 |   └─Table Scan | dat   |       1 |
                            -----------------------------------------
                            
                              0 - keys: [date_report]
                              1 - keys: [date_report]
                                  values: [count()]
                            
                            Note
                              - output ordered by date_report
                            """)
                    .assertsPlan("""
                            Encode sort light
                              keys: [date_report]
                                Async Group By workers: 1
                                  keys: [date_report]
                                  values: [count(*)]
                                  filter: null
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: dat
                            """);
            assertQuery(query)
                    .timestamp("date_report")
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            date_report\tcount
                            1970-01-01T00:00:00.000000Z\t3
                            1970-01-02T00:00:00.000000Z\t4
                            1970-01-03T00:00:00.000000Z\t3
                            """);
        });
    }

    @Test
    public void test4GroupByWithNonAggregateExpressionUsingAliasDefinedOnSameLevel4() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, rnd.nextInt(4));

        assertMemoryLeak(() -> {
            execute("create table dat as ( select cast(86400000000*(x%3) as timestamp) as date_report from long_sequence(10))");
            String query = "select date_report, ordr.date_report,  count(*) " +
                    "from dat ordr " +
                    "group by date_report, ordr.date_report " +
                    "order by ordr.date_report";

            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Sort             |       |       1 |
                            |  1 | └─Projection     |       |       1 |
                            |  2 |   └─Group By     |       |       1 |
                            |  3 |     └─Table Scan | dat   |       1 |
                            -------------------------------------------
                            
                              0 - keys: [date_report1]
                              1 - columns: [date_report, date_report AS date_report1, count]
                              2 - keys: [date_report]
                                  values: [count()]
                            
                            Note
                              - output ordered by date_report1
                            """)
                    .assertsPlan("""
                            Encode sort light
                              keys: [date_report1]
                                SelectedRecord
                                    Async Group By workers: 1
                                      keys: [date_report]
                                      values: [count(*)]
                                      filter: null
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: dat
                            """);

            assertQuery(query)
                    .timestamp("date_report1")
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            date_report\tdate_report1\tcount
                            1970-01-01T00:00:00.000000Z\t1970-01-01T00:00:00.000000Z\t3
                            1970-01-02T00:00:00.000000Z\t1970-01-02T00:00:00.000000Z\t4
                            1970-01-03T00:00:00.000000Z\t1970-01-03T00:00:00.000000Z\t3
                            """);
        });
    }

    @Test
    public void test4GroupByWithNonAggregateExpressionUsingAliasDefinedOnSameLevel5() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, rnd.nextInt(4));

        assertMemoryLeak(() -> {
            execute("create table dat as ( select cast(86400000000*(x%3) as timestamp) as date_report from long_sequence(10))");
            String query = "select date_report, dateadd('d', -1, ordr.date_report) as minusday, dateadd('d', 1, date_report) as plusday, " +
                    "concat('1', ordr.date_report, '3'), count(*) " +
                    "from dat ordr " +
                    "group by dateadd('d', -1, date_report), ordr.date_report " +
                    "order by ordr.date_report";

            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Sort             |       |       1 |
                            |  1 | └─Projection     |       |       1 |
                            |  2 |   └─Group By     |       |       1 |
                            |  3 |     └─Table Scan | dat   |       1 |
                            -------------------------------------------
                            
                              0 - keys: [date_report]
                              1 - columns: [date_report, dateadd AS minusday, dateadd('d', 1, date_report) AS plusday, concat('1', date_report, '3'), count]
                              2 - keys: [dateadd('d', -1, date_report), date_report]
                                  values: [count()]
                            
                            Note
                              - output ordered by date_report
                            """)
                    .assertsPlan("""
                            Encode sort light
                              keys: [date_report]
                                VirtualRecord
                                  functions: [date_report,dateadd,dateadd('d',1,date_report),concat(['1',date_report,'3']),count]
                                    Async Group By workers: 1
                                      keys: [dateadd,date_report]
                                      keyFunctions: [dateadd('d',-1,date_report)]
                                      values: [count(*)]
                                      filter: null
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: dat
                            """);

            assertQuery(query)
                    .timestamp("date_report")
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            date_report\tminusday\tplusday\tconcat\tcount
                            1970-01-01T00:00:00.000000Z\t1969-12-31T00:00:00.000000Z\t1970-01-02T00:00:00.000000Z\t11970-01-01T00:00:00.000000Z3\t3
                            1970-01-02T00:00:00.000000Z\t1970-01-01T00:00:00.000000Z\t1970-01-03T00:00:00.000000Z\t11970-01-02T00:00:00.000000Z3\t4
                            1970-01-03T00:00:00.000000Z\t1970-01-02T00:00:00.000000Z\t1970-01-04T00:00:00.000000Z\t11970-01-03T00:00:00.000000Z3\t3
                            """);
        });
    }

    @Test
    public void test5GroupByWithNonAggregateExpressionUsingKeyColumn() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, rnd.nextInt(4));

        assertMemoryLeak(() -> {
            execute("create table dat as ( select cast(86400000000*(x%3) as timestamp) as date_report from long_sequence(10))");
            String query = """
                    select ordr.date_report, to_str(ordr.date_report, 'dd.MM.yyyy') as dt, \
                    dateadd('d', 1, date_report) as plusday, dateadd('d', -1, ordr.date_report) as minusday, count(*)
                    from dat ordr
                    group by ordr.date_report
                    order by ordr.date_report""";

            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Sort             |       |       1 |
                            |  1 | └─Projection     |       |       1 |
                            |  2 |   └─Group By     |       |       1 |
                            |  3 |     └─Table Scan | dat   |       1 |
                            -------------------------------------------
                            
                              0 - keys: [date_report]
                              1 - columns: [date_report, to_str(date_report, 'dd.MM.yyyy') AS dt, dateadd('d', 1, date_report) AS plusday, dateadd('d', -1, date_report) AS minusday, count]
                              2 - keys: [date_report]
                                  values: [count()]
                            
                            Note
                              - output ordered by date_report
                            """)
                    .assertsPlan("""
                            Encode sort light
                              keys: [date_report]
                                VirtualRecord
                                  functions: [date_report,to_str(date_report),dateadd('d',1,date_report),dateadd('d',-1,date_report),count]
                                    Async Group By workers: 1
                                      keys: [date_report]
                                      values: [count(*)]
                                      filter: null
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: dat
                            """);

            assertQuery(query)
                    .timestamp("date_report")
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            date_report\tdt\tplusday\tminusday\tcount
                            1970-01-01T00:00:00.000000Z\t01.01.1970\t1970-01-02T00:00:00.000000Z\t1969-12-31T00:00:00.000000Z\t3
                            1970-01-02T00:00:00.000000Z\t02.01.1970\t1970-01-03T00:00:00.000000Z\t1970-01-01T00:00:00.000000Z\t4
                            1970-01-03T00:00:00.000000Z\t03.01.1970\t1970-01-04T00:00:00.000000Z\t1970-01-02T00:00:00.000000Z\t3
                            """);
        });
    }

    @Test
    public void test6GroupByWithNonAggregateExpressionUsingKeyColumn1() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, rnd.nextInt(4));

        assertMemoryLeak(() -> {
            execute("create table ord as ( select cast(86400000000*(x%3) as timestamp) as date_report, x from long_sequence(10))");
            execute("create table det as ( select cast(86400000000*(10+x%3) as timestamp) as date_report, x from long_sequence(10))");

            String query = "select details.date_report, " +
                    " to_str(details.date_report, 'dd.MM.yyyy') as dt, " +
                    " dateadd('d', 1, details.date_report) as plusday, " +
                    " min(details.x), " +
                    " count(*), " +
                    " min(dateadd('d', -1, ordr.date_report)) as minminusday " +
                    "from ord ordr " +
                    "join det details on ordr.x = details.x " +
                    "group by details.date_report " +
                    "order by details.date_report";

            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------------
                            | Id | Operation            | Table | Workers |
                            -----------------------------------------------
                            |  0 | Sort                 |       |       1 |
                            |  1 | └─Projection         |       |       1 |
                            |  2 |   └─Group By         |       |       1 |
                            |* 3 |     └─Hash Join      |       |       1 |
                            |  4 |       ├─Table Scan   | ord   |       1 |
                            |  5 |       └─Hash Build   |       |       1 |
                            |  6 |         └─Table Scan | det   |       1 |
                            -----------------------------------------------
                            
                              0 - keys: [date_report]
                              1 - columns: [date_report, to_str(date_report, 'dd.MM.yyyy') AS dt, dateadd('d', 1, date_report) AS plusday, min, count, minminusday]
                              2 - keys: [details.date_report]
                                  values: [min(details.x), count(), min(dateadd('d', -1, ordr.date_report)) AS minminusday]
                              3 - condition: ordr.x = details.x
                            
                            Note
                              - output ordered by date_report
                            """)
                    .assertsPlan("""
                            Encode sort light
                              keys: [date_report]
                                VirtualRecord
                                  functions: [date_report,to_str(date_report),dateadd('d',1,date_report),min,count,minminusday]
                                    Async Hash Join Group By workers: 1
                                      logicalJoinType: inner
                                      physicalJoinType: inner
                                      inputSwapped: false
                                      condition: ordr.x=details.x
                                      buildStrategy: shared
                                      buildPayload: copied when the probe is large enough
                                      keys: [date_report]
                                      values: [min(details.x),count(*),min(dateadd('d',-1,ordr.date_report))]
                                        Probe
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: ord
                                        Build
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: det
                            """);

            assertQuery(query)
                    .timestamp("date_report")
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            date_report\tdt\tplusday\tmin\tcount\tminminusday
                            1970-01-11T00:00:00.000000Z\t11.01.1970\t1970-01-12T00:00:00.000000Z\t3\t3\t1969-12-31T00:00:00.000000Z
                            1970-01-12T00:00:00.000000Z\t12.01.1970\t1970-01-13T00:00:00.000000Z\t1\t4\t1970-01-01T00:00:00.000000Z
                            1970-01-13T00:00:00.000000Z\t13.01.1970\t1970-01-14T00:00:00.000000Z\t2\t3\t1970-01-02T00:00:00.000000Z
                            """);
        });
    }

    @Test
    public void test6GroupByWithNonAggregateExpressionUsingKeyColumn2() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, rnd.nextInt(4));

        assertMemoryLeak(() -> {
            execute("create table ord as ( select cast(86400000000*(x%3) as timestamp) as date_report, x from long_sequence(10))");
            execute("create table det as ( select cast(86400000000*(10+x%3) as timestamp) as date_report, x from long_sequence(10))");

            String query = "select details.date_report, to_str(date_report, 'dd.MM.yyyy') as dt, min(details.x), count(*) " +
                    "from ord ordr " +
                    "join det details on ordr.x = details.x " +
                    "group by details.date_report " +
                    "order by details.date_report";
            assertError(query, "[35] Ambiguous column [name=date_report]");
        });
    }

    @Test
    public void test6GroupByWithNonAggregateExpressionUsingKeyColumn3() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, rnd.nextInt(4));

        assertMemoryLeak(() -> {
            execute("create table ord as ( select cast(86400000000*(x%3) as timestamp) as date_report, x from long_sequence(10))");
            execute("create table det as ( select cast(86400000000*(10+x%3) as timestamp) as date_report, x from long_sequence(10))");

            String query = "select details.date_report, dateadd('d', 1, date_report), min(details.x), count(*) " +
                    "from ord ordr " +
                    "join det details on ordr.x = details.x " +
                    "group by details.date_report " +
                    "order by details.date_report";
            assertError(query, "[44] Ambiguous column [name=date_report]");
        });
    }

    @Test
    public void testCountDoubleTakesInfinityForNull() throws Exception {
        // NaN and +/-Infinity are the NULL of DOUBLE (Numbers.isNull(double)): the vectorized count, which a
        // column argument takes, serial or parallel, counts what the row-by-row count of an expression counts,
        // and so does array_count() over a column array and over a literal
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT x % 2 k, CASE x % 5 WHEN 0 THEN 1.0 WHEN 1 THEN NULL WHEN 2 THEN 'Infinity'::DOUBLE
                            WHEN 3 THEN '-Infinity'::DOUBLE ELSE 2.0 END d
                        FROM long_sequence(10)
                    )
                    """);
            for (int i = 0; i < 4; i++) {
                sqlExecutionContext.setParallelGroupByEnabled(i < 2);
                final String argument = i % 2 == 0 ? "d" : "d + 0";
                assertQuery("SELECT count(" + argument + ") c, count() n FROM t")
                        .noLeakCheck()
                        .expectSize()
                        .noRandomAccess()
                        .returns("c\tn\n4\t10\n");
                assertQuery("SELECT k, count(" + argument + ") c FROM t ORDER BY k")
                        .noLeakCheck()
                        .expectSize()
                        .returns("k\tc\n0\t2\n1\t2\n");
            }
            execute("CREATE TABLE a AS (SELECT ARRAY[1.0, 'Infinity'::DOUBLE, NULL, '-Infinity'::DOUBLE, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0] arr FROM long_sequence(1))");
            assertQuery("SELECT array_count(arr) c, array_count(arr[2:]) s FROM a")
                    .noLeakCheck()
                    .expectSize()
                    .returns("c\ts\n7\t6\n");
            assertQuery("SELECT array_count(ARRAY[1.0, 'Infinity'::DOUBLE, NULL, '-Infinity'::DOUBLE, 2.0]) c")
                    .noLeakCheck()
                    .expectSize()
                    .returns("c\n2\n");
        });
    }

    @Test
    public void testCountStarInExpressions() throws Exception {
        assertQuery("SELECT count(*) + count(*) AS s, coalesce(count(*), 5) AS c, 2 * count(*) AS d FROM t")
                .ddl("CREATE TABLE t AS (SELECT x AS v FROM long_sequence(3))")
                .expectSize()
                .noRandomAccess()
                .returns("""
                        s\tc\td
                        6\t3\t6
                        """);
    }

    @Test
    public void testCountStarInWindowSpec() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x AS a, x AS b FROM long_sequence(3))");
            assertExceptionNoLeakCheck(
                    "SELECT row_number() OVER (PARTITION BY count(*)) FROM t",
                    7,
                    "aggregate functions in partition by are not supported",
                    false
            );
            assertExceptionNoLeakCheck(
                    "SELECT row_number() OVER (PARTITION BY 2 * count(*)) FROM t",
                    43,
                    "Aggregate function cannot be passed as an argument",
                    false
            );
            assertExceptionNoLeakCheck(
                    "SELECT row_number() OVER w FROM t WINDOW w AS (PARTITION BY 2 * count(*))",
                    64,
                    "Aggregate function cannot be passed as an argument",
                    false
            );
        });
    }

    @Test
    public void testGroupByAliasInDifferentOrder1() throws Exception {
        assertQuery("select key1 as k1, key2 as k2, count(*) from t group by k2, k1 order by 1, 2")
                .ddl("create table t as ( select x%2 key1, x%4 key2, x as value from long_sequence(10)); ")
                .expectSize()
                .returns("""
                        k1\tk2\tcount
                        0\t0\t2
                        0\t2\t3
                        1\t1\t3
                        1\t3\t2
                        """);
    }

    @Test
    public void testGroupByAliasInDifferentOrder2() throws Exception {
        assertQuery("select key1+1 as k1, key2 as k2, count(*) from t group by k2, k1 order by 1, 2")
                .ddl("create table t as ( select x%2 key1, x%4 key2, x as value from long_sequence(10));")
                .expectSize()
                .returns("""
                        k1\tk2\tcount
                        1\t0\t2
                        1\t2\t3
                        2\t1\t3
                        2\t3\t2
                        """);
    }

    @Test
    public void testGroupByAllIndexedColumns() throws Exception {
        assertQuery("SELECT first(ts) as time, s1, first(s2), first(d1), first(d2) " +
                "FROM x " +
                "WHERE ts BETWEEN '2023-05-16T00:00:00.00Z' AND '2023-05-16T00:10:00.00Z' " +
                "AND s2 = ('foo') " +
                "GROUP BY s1, s2 " +
                "ORDER BY s1, s2;")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        "   rnd_symbol('a','b','c') s1," +
                        "   rnd_symbol('foo','bar') s2," +
                        "   rnd_double(1) d1," +
                        "   rnd_double(1) d2," +
                        "   timestamp_sequence('2023-05-16T00:00:00.00000Z', 60*1000000L) ts" +
                        "   from long_sequence(100)" +
                        "), index(s1), index(s2) timestamp(ts) partition by DAY")
                .expectSize()
                .returns("""
                        time\ts1\tfirst\tfirst1\tfirst2
                        2023-05-16T00:00:00.000000Z\ta\tfoo\tnull\t0.08486964232560668
                        2023-05-16T00:02:00.000000Z\tb\tfoo\t0.8899286912289663\t0.6254021542412018
                        2023-05-16T00:05:00.000000Z\tc\tfoo\t0.1985581797355932\t0.33608255572515877
                        """);
    }

    @Test
    public void testGroupByArrayKeyDoesNotLeak() throws Exception {
        // Regression: count_distinct(<expression>) over a row source rewrites to
        //   count(*) FROM (SELECT <expr> FROM ... WHERE <expr> IS NOT NULL GROUP BY <expr>)
        // When <expr> is an ARRAY constructor, GroupByUtils rejects the GROUP BY
        // key as "unsupported type of expression". The first column loop in
        // assembleGroupByFunctions adds the parsed ARRAY Function to both outer
        // and inner projection lists, then the third loop replaces the outer
        // entry with a column-ref Function -- leaving the original ARRAY (and
        // its NATIVE_ND_ARRAY backing) reachable only via the inner list. The
        // failure-path cleanup now walks both lists and frees each unique
        // reference exactly once.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES (1, '2024-01-01T00:00:00.000000Z')");
            for (String q : new String[]{
                    "SELECT count_distinct(ARRAY[0.9873]) FROM t WHERE ts < ts",
                    "SELECT count_distinct(ARRAY[ARRAY[0.7172, 0.6604, 0.0546]," +
                            " ARRAY[0.1216, 0.4188, 0.8926]]) FROM t WHERE ts < ts",
            }) {
                try {
                    engine.select(q, sqlExecutionContext).close();
                    Assert.fail("expected SqlException");
                } catch (SqlException expected) {
                    TestUtils.assertContains(expected.getFlyweightMessage(),
                            "unsupported type of expression");
                }
            }
        });
    }

    @Test
    public void testGroupByBrokenColumnAfterTimestampClosesFunctionsOnce() throws Exception {
        // Regression: assembleGroupByFunctions's first column loop adds the
        // designated timestamp column as a null placeholder on the outer
        // projection list but skips the inner list, so subsequent non-timestamp
        // columns sit at outer[i] and inner[i-1]. When a later column fails to
        // parse, the failure-path cleanup must dedupe shared Function references
        // by reference identity rather than by index. A naive index-aligned
        // dedup would close every shared reference past the timestamp slot
        // twice and underflow the native allocator counter; assertMemoryLeak
        // catches the imbalance.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (c0 INT, c1 INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES (1, 10, '2024-01-01T00:00:00.000000Z')");
            try {
                engine.select(
                        "SELECT ts, c0, c1, sum(nonexistent_col) FROM t SAMPLE BY 1h",
                        sqlExecutionContext
                ).close();
                Assert.fail("expected SqlException");
            } catch (SqlException expected) {
                TestUtils.assertContains(expected.getFlyweightMessage(), "Invalid column");
            }
        });
    }

    @Test
    public void testGroupByCastOverColumnStaysKey() throws Exception {
        // Regression: AggregateBinder.isConstantGroupingExpression must reject
        // a cast over a real column. (x)::STRING contains a LITERAL
        // child that fails the type check, so the cast is not lifted into the
        // outer projection and the column stays a real GROUP BY key.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x INT)");
            execute("INSERT INTO t VALUES (1), (2), (3)");
            assertQuery("SELECT (x)::STRING AS e0, count() AS a0 FROM t GROUP BY 1 ORDER BY 1")
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            e0\ta0
                            1\t1
                            2\t1
                            3\t1
                            """);
        });
    }

    @Test
    public void testGroupByColumnIdx1() throws Exception {
        assertQuery("select key, count(*) from t group by 1 order by 1")
                .ddl("create table t as ( select x%2 as key, x as value from long_sequence(100))")
                .expectSize()
                .returns("""
                        key\tcount
                        0\t50
                        1\t50
                        """);
    }

    @Test
    public void testGroupByColumnIdx2() throws Exception {
        assertQuery("select key, count(*) from t group by 1, 1 order by 1")
                .ddl("create table t as ( select x%2 as key, x as value from long_sequence(100));")
                .expectSize()
                .returns("""
                        key\tcount
                        0\t50
                        1\t50
                        """);
    }

    @Test
    public void testGroupByColumnIdx3() throws Exception {
        assertQuery("select key, count(*) from t group by key, 1 order by 1")
                .ddl("create table t as ( select x%2 as key, x as value from long_sequence(100));")
                .expectSize()
                .returns("""
                        key\tcount
                        0\t50
                        1\t50
                        """);
    }

    @Test
    public void testGroupByColumnIdx4() throws Exception {
        assertQuery("select key+1, count(*) from t group by key, 1 order by key+1")
                .ddl("create table t as ( select x%2 as key, x as value from long_sequence(100));")
                .expectSize()
                .returns("""
                        column\tcount
                        1\t50
                        2\t50
                        """);
    }

    @Test
    public void testGroupByColumnIdx5() throws Exception {
        assertQuery("select key+1 as z, count(*) from t group by key, 1 order by z")
                .ddl("create table t as ( select x%2 as key, x as value from long_sequence(100));")
                .expectSize()
                .returns("""
                        z\tcount
                        1\t50
                        2\t50
                        """);
    }

    @Test
    public void testGroupByColumnIdx6() throws Exception {
        assertQuery("select key+1, count(*) from t group by key, 1 order by 1")
                .ddl("create table t as ( select x%2 as key, x as value from long_sequence(100));")
                .expectSize()
                .returns("""
                        column\tcount
                        1\t50
                        2\t50
                        """);
    }

    @Test
    public void testGroupByColumnIdx7() throws Exception {
        assertQuery("select key+1, count(*) from t group by key, 1 order by key+3 desc")
                .ddl("create table t as ( select x%2 as key, x as value from long_sequence(100));")
                .expectSize()
                .returns("""
                        column\tcount
                        2\t50
                        1\t50
                        """);
    }

    @Test
    public void testGroupByColumnIdx8() throws Exception {
        assertQuery("select key+1, key, key, count(*) from t group by key order by 1,2,3 desc")
                .ddl("create table t as ( select x%2 as key, x as value from long_sequence(100));")
                .expectSize()
                .returns("""
                        column\tkey\tkey1\tcount
                        1\t0\t0\t50
                        2\t1\t1\t50
                        """);
    }

    @Test
    public void testDistinctOrderByAggregateOverOmittedKey() throws Exception {
        // the groups of a = 1 and a = 2 make one row, which no single count() orders
        assertMemoryLeak(() -> {
            execute("CREATE TABLE g AS (SELECT (x / 3 + 1)::INT a, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(3)) TIMESTAMP(ts)");
            assertQuery("SELECT a, count() c FROM g ORDER BY a")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            a\tc
                            1\t2
                            2\t1
                            """);
            assertQuery("SELECT DISTINCT a + count() c FROM g ORDER BY c")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            c
                            3
                            """);
            assertQuery("SELECT DISTINCT a, a + count() c FROM g ORDER BY count()")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            a\tc
                            2\t3
                            1\t3
                            """);
            assertQuery("SELECT DISTINCT a, a = (SELECT min(a) FROM g) AND count() > 1 c FROM g ORDER BY count()")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            a\tc
                            2\tfalse
                            1\ttrue
                            """);
            for (String query : new String[]{
                    "SELECT DISTINCT a + count() c FROM g ORDER BY ",
                    "SELECT DISTINCT a + count() c FROM g GROUP BY a ORDER BY ",
                    "SELECT DISTINCT a + count() c, ts FROM g SAMPLE BY 1d ORDER BY ",
                    "SELECT DISTINCT count() c, ts FROM g SAMPLE BY 1d ROLLUP(a) ORDER BY "
            }) {
                assertQuery(query + "max(a)")
                        .noLeakCheck()
                        .fails(query.length(), "ORDER BY expressions must appear in select list. Invalid column: max");
            }
        });
    }

    @Test
    public void testDistinctOrderByExpressionOverAliasNextToAggregates() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE d (a INT, b INT)");
            execute("INSERT INTO d VALUES (1, 10), (2, 20), (2, 20)");
            final String expected = """
                    k\tc
                    2\t22
                    1\t11
                    """;
            for (String order : new String[]{"10 - k", "10 - K", "10 - \"k\"", "10 - a", "-abs(k), c", "k = (SELECT 1)"}) {
                assertQuery("SELECT DISTINCT a k, b + count() c FROM d ORDER BY " + order)
                        .noLeakCheck()
                        .expectSize()
                        .returns(expected);
            }
            // as without DISTINCT, an expression resolves no alias of a computed value, and none next to GROUP BY
            for (String[] query : new String[][]{
                    {"SELECT DISTINCT a + 1 k, b + count() c FROM d ORDER BY 10 - ", "k"},
                    {"SELECT DISTINCT a k, b + count() c FROM d ORDER BY -", "c"},
                    {"SELECT DISTINCT a k, count() c FROM d GROUP BY a ORDER BY 10 - ", "k"}
            }) {
                assertQuery(query[0] + query[1])
                        .noLeakCheck()
                        .fails(query[0].length(), "Invalid column: " + query[1]);
            }
            // a column of the table hides the alias that spells its name
            assertQuery("SELECT DISTINCT a b, b + count() c FROM d ORDER BY 100 - b")
                    .noLeakCheck()
                    .fails(57, "ORDER BY expressions must appear in select list. Invalid column: b");
        });
    }

    @Test
    public void testDistinctOrderByExpressionOverSelectAlias() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (v LONG)");
            execute("INSERT INTO t VALUES (-3), (2), (-1), (2)");
            final String expected = """
                    Total
                    -1
                    2
                    -3
                    """;
            assertQuery("SELECT DISTINCT v AS Total FROM t ORDER BY abs(Total)").noLeakCheck().expectSize().returns(expected);
            assertQuery("SELECT DISTINCT v AS \"Total\" FROM t ORDER BY abs(\"Total\")").noLeakCheck().expectSize().returns(expected);
            assertQuery("SELECT DISTINCT v AS Total FROM t ORDER BY abs(\"Total\")").noLeakCheck().expectSize().returns(expected);
            assertQuery("SELECT DISTINCT v AS \"Total\" FROM t ORDER BY abs(total)").noLeakCheck().expectSize().returns(expected);
        });
    }

    @Test
    public void testDistinctSymbolOptimizationOnQuoteProtectedAlias() throws Exception {
        // SELECT DISTINCT over an indexed SYMBOL takes the distinct-symbol optimization in
        // AggregateFactoryGenerator, which builds the result metadata name via toColumnName. A
        // compiler-protected alias (dotted or operator token) must surface clean, not quoted.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (s SYMBOL INDEX)");
            execute("INSERT INTO t VALUES ('x'), ('y'), ('x')");
            assertQuery("SELECT DISTINCT s AS \"a.b\" FROM t ORDER BY 1")
                    .noLeakCheck()
                    .expectSize()
                    .returns("a.b\nx\ny\n");
            assertQuery("SELECT DISTINCT s AS \"in\" FROM t ORDER BY 1")
                    .noLeakCheck()
                    .expectSize()
                    .returns("in\nx\ny\n");
        });
    }

    @Test
    public void testGroupByKeyOnQuoteProtectedAlias() throws Exception {
        // A GROUP BY key that is a compiler-protected alias (dotted or operator token), referenced
        // through the qualified subquery form, must resolve (the key-index strip-retry) and surface a
        // clean column name (the GroupByUtils keep-alias metadata path via toColumnName).
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (g INT, v DOUBLE)");
            execute("INSERT INTO t VALUES (1, 10.0), (1, 20.0), (2, 30.0)");
            assertQuery("SELECT sub.\"a.b\", sum(v) FROM (SELECT g AS \"a.b\", v FROM t) sub GROUP BY sub.\"a.b\" ORDER BY 1")
                    .noLeakCheck()
                    .expectSize()
                    .returns("a.b\tsum\n1\t30.0\n2\t30.0\n");
            assertQuery("SELECT sub.\"in\", sum(v) FROM (SELECT g AS \"in\", v FROM t) sub GROUP BY sub.\"in\" ORDER BY 1")
                    .noLeakCheck()
                    .expectSize()
                    .returns("in\tsum\n1\t30.0\n2\t30.0\n");
        });
    }

    @Test
    public void testGroupByConditionsOverNestedCase() throws Exception {
        // each CASE reads the value of the CASE under it once, although the block groups by a condition on that value
        assertMemoryLeak(() -> {
            createHavingTable();
            String value = "x";
            final StringSink keys = new StringSink();
            for (int i = 0; i < 16; i++) {
                keys.put(", ").put(value).put(" = 1");
                value = "CASE " + value + " WHEN 1 THEN 2 WHEN 2 THEN 3 WHEN 3 THEN 1 ELSE 0 END";
            }
            final String expected = """
                    x\tv
                    null\t0
                    1\t2
                    2\t3
                    3\t1
                    5\t0
                    7\t0
                    """;
            assertQuery("SELECT x, " + value + " v FROM t GROUP BY x" + keys + " ORDER BY x")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
            assertQuery("SELECT x, " + value + " v FROM t GROUP BY x" + keys + " HAVING (" + value + ") >= 0 ORDER BY x")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testGroupByConstantRepeatedInPattern() throws Exception {
        // IN, LIKE and regular expressions take a constant, which a key of the same spelling does not replace
        assertMemoryLeak(() -> {
            execute("CREATE TABLE names (name VARCHAR)");
            execute("INSERT INTO names VALUES ('abc'), ('aaa'), (NULL)");
            for (String call : new String[]{"max(name) IN ('abc', 'q')", "max(name) LIKE 'abc'", "max(name) ~ 'abc'"}) {
                for (String where : new String[]{"", " WHERE name <> 'abc'"}) {
                    final boolean isMatch = where.isEmpty();
                    for (String group : new String[]{" GROUP BY tag", " GROUP BY 'abc'", " GROUP BY 1"}) {
                        assertQuery("SELECT 'abc' tag, " + call + " b FROM names" + where + group)
                                .noLeakCheck()
                                .expectSize()
                                .returns("tag\tb\nabc\t" + isMatch + "\n");
                        assertQuery("SELECT 'abc' tag FROM names" + where + group + " HAVING " + call)
                                .noLeakCheck()
                                .returns(isMatch ? "tag\nabc\n" : "tag\n");
                        assertQuery("SELECT 'abc' tag FROM names" + where + group + " ORDER BY " + call)
                                .noLeakCheck()
                                .expectSize()
                                .returns("tag\nabc\n");
                    }
                }
            }
            execute("CREATE TABLE tagged AS (SELECT name, name::SYMBOL sym FROM names WHERE name IS NOT NULL)");
            assertQuery("SELECT 'abc' tag, sym, max(name) IN ('abc', 'q') b FROM tagged GROUP BY tag, ROLLUP(sym) ORDER BY sym")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            tag\tsym\tb
                            abc\t\ttrue
                            abc\taaa\tfalse
                            abc\tabc\ttrue
                            """);
            // the key itself, and a constant computed with
            assertQuery("SELECT 'abc' tag, 'abc' copy, concat('abc', max(name)) c FROM names GROUP BY tag HAVING tag = 'abc' AND 'abc' = tag")
                    .noLeakCheck()
                    .returns("""
                            tag\tcopy\tc
                            abc\tabc\tabcabc
                            """);
        });
    }

    @Test
    public void testGroupByConstantsOnlyMultiKey() throws Exception {
        // SqlOptimiser drops effectively-constant GROUP BY keys when at least one
        // other group-by key remains, but used to leave the dropped entries in
        // groupByModel.getGroupBy(). validateGroupByColumns then iterated the
        // stale list and threw "group by column does not match any key column"
        // for any all-constant explicit GROUP BY. Bind variables hid the bug
        // because :bN::TYPE is a FUNCTION node and not effectively-constant.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (c2 STRING)");
            execute("INSERT INTO t VALUES ('J'), ('K')");
            String expected = """
                    e0\te1\ta0
                    true\tJ\t1
                    """;
            String body = "FROM (SELECT c2 AS k, count() AS cnt FROM t)\nWHERE k > 'A'\n";
            assertQuery("SELECT true AS e0, 'J' AS e1, max(cnt) AS a0\n" + body + "GROUP BY e0, e1")
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);
            assertQuery("SELECT true AS e0, 'J' AS e1, max(cnt) AS a0\n" + body + "GROUP BY e0, 2")
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);
            assertQuery("SELECT true AS e0, 'J' AS e1, max(cnt) AS a0\n" + body + "GROUP BY 1, 2")
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);
        });
    }

    @Test
    public void testGroupByConstantsOnlySingleKey() throws Exception {
        // Companion to testGroupByConstantsOnlyMultiKey: the single-key
        // all-constant shape that originally surfaced the bug. With the
        // effectively-constant key dropped from the inner GROUP BY, the
        // optimiser must collapse to a non-keyed aggregate and still emit
        // the lifted constant in the outer projection.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x INT)");
            execute("INSERT INTO t VALUES (1), (2), (3)");
            String expected = """
                    e0\ta0
                    true\t3
                    """;
            assertQuery("SELECT true AS e0, max(x) AS a0 FROM t GROUP BY e0")
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);
            assertQuery("SELECT true AS e0, max(x) AS a0 FROM t GROUP BY 1")
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);
        });
    }

    @Test
    public void testGroupByCursorSubQueryInAggregateArgument() throws Exception {
        // FunctionParser generates a cursor sub-query while GroupByUtils.assembleGroupByFunctions()
        // parses the aggregate argument. The sub-query's hash join must not leave its key and value
        // types in the GROUP BY's map layout.
        assertMemoryLeak(() -> {
            createCursorSubQueryTables();
            final String hashJoinSet = "(SELECT r.c1::SYMBOL FROM tb2 r JOIN tc2 n ON n.cts = r.rts)";
            final String hashJoinScalar = "(SELECT r.rts FROM tb2 r JOIN tc2 n ON n.cts = r.rts ORDER BY r.rts LIMIT 1)";
            for (boolean isParallel : new boolean[]{true, false}) {
                sqlExecutionContext.setParallelGroupByEnabled(isParallel);
                assertQuery("SELECT sum(CASE WHEN s IN " + hashJoinSet + " THEN 1 ELSE 0 END) c FROM tsym")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                c
                                2
                                """);
                assertQuery("SELECT count() c, sum(CASE WHEN s IN " + hashJoinSet + " THEN v ELSE 0 END) d FROM tsym")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                c\td
                                3\t30
                                """);
                assertQuery("SELECT s, sum(CASE WHEN ts > " + hashJoinScalar + " THEN v ELSE 0 END) c FROM tsym GROUP BY s ORDER BY s")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                s\tc
                                10\t0
                                20\t20
                                7\t7
                                """);
                assertQuery("SELECT v, sum(CASE WHEN s IN " + hashJoinSet + " THEN 1 ELSE 0 END) c FROM tsym GROUP BY v ORDER BY v")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                v\tc
                                7\t0
                                10\t1
                                20\t1
                                """);
            }
        });
    }

    @Test
    public void testGroupByCursorSubQueryInHorizonJoin() throws Exception {
        // HORIZON JOIN assembles its GROUP BY functions over the join; a cursor sub-query in a key or
        // an aggregate argument must not change the key and value types of its map.
        assertMemoryLeak(() -> {
            createCursorSubQueryTables();
            execute("CREATE TABLE tsym2 (s SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO tsym2 VALUES ('a', '2020-01-01T00:20'), ('b', '2020-01-01T01:20')");
            final String hashJoinSet = "(SELECT r.c1::SYMBOL FROM tb2 r JOIN tc2 n ON n.cts = r.rts)";
            final String horizon = " FROM tsym AS t HORIZON JOIN tsym2 AS p ON (t.s = p.s) RANGE FROM 0s TO 2s STEP 1s AS h";
            for (boolean isParallel : new boolean[]{true, false}) {
                sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
                assertQuery("SELECT h.offset / 1_000_000 k, sum(CASE WHEN t.s IN " + hashJoinSet + " THEN t.v ELSE 0 END) c" + horizon + " ORDER BY k")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                k\tc
                                0\t30
                                1\t30
                                2\t30
                                """);
                assertQuery("SELECT t.s IN " + hashJoinSet + " k, count() c" + horizon + " ORDER BY k")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                k\tc
                                false\t3
                                true\t6
                                """);
            }
        });
    }

    @Test
    public void testGroupByCursorSubQueryInKey() throws Exception {
        // FunctionParser generates a cursor sub-query while GroupByUtils.assembleGroupByFunctions()
        // parses the GROUP BY key. The sub-query's hash join or sort must not leave its key types,
        // value types or sort columns in the GROUP BY's map layout and key column filter.
        assertMemoryLeak(() -> {
            createCursorSubQueryTables();
            final String hashJoinSet = "(SELECT r.c1::SYMBOL FROM tb2 r JOIN tc2 n ON n.cts = r.rts)";
            final String sortSet = "(SELECT c1::SYMBOL FROM tb2 ORDER BY c1 DESC)";
            final String hashJoinScalar = "(SELECT r.rts FROM tb2 r JOIN tc2 n ON n.cts = r.rts ORDER BY r.rts LIMIT 1)";
            for (boolean isParallel : new boolean[]{true, false}) {
                sqlExecutionContext.setParallelGroupByEnabled(isParallel);
                assertQuery("SELECT count() c FROM tsym GROUP BY s IN " + hashJoinSet + " ORDER BY c")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                c
                                1
                                2
                                """);
                assertQuery("SELECT s IN " + sortSet + " k, count() c FROM tsym GROUP BY k ORDER BY k")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                k\tc
                                false\t1
                                true\t2
                                """);
                assertQuery("SELECT ts > " + hashJoinScalar + " k, count() c FROM tsym GROUP BY k ORDER BY k")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                k\tc
                                false\t1
                                true\t2
                                """);
                assertQuery("SELECT s, s IN " + hashJoinSet + " k, count() c FROM tsym GROUP BY s, k ORDER BY s")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                s\tk\tc
                                10\ttrue\t1
                                20\ttrue\t1
                                7\tfalse\t1
                                """);
                assertQuery("SELECT DISTINCT s IN " + hashJoinSet + " k FROM tsym ORDER BY k")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                k
                                false
                                true
                                """);
            }
        });
    }

    @Test
    public void testGroupByCursorSubQueryInSampleBy() throws Exception {
        // SAMPLE BY, with and without the GROUP BY rewrite, assembles its functions the same way; a
        // cursor sub-query in an aggregate argument must not change the key and value types of its map.
        assertMemoryLeak(() -> {
            createCursorSubQueryTables();
            final String hashJoinSet = "(SELECT r.c1::SYMBOL FROM tb2 r JOIN tc2 n ON n.cts = r.rts)";
            final String sortSet = "(SELECT c1::SYMBOL FROM tb2 ORDER BY c1 DESC)";
            final String aggregate = "SELECT ts, sum(CASE WHEN s IN " + hashJoinSet + " THEN v ELSE 0 END) c";
            for (boolean isParallel : new boolean[]{true, false}) {
                sqlExecutionContext.setParallelGroupByEnabled(isParallel);
                assertQuery(aggregate + " FROM tsym SAMPLE BY 30m FILL(LINEAR)")
                        .noLeakCheck()
                        .expectSize()
                        .timestamp("ts")
                        .returns("""
                                ts\tc
                                2020-01-01T00:00:00.000000Z\t10
                                2020-01-01T00:30:00.000000Z\t15
                                2020-01-01T01:00:00.000000Z\t20
                                2020-01-01T01:30:00.000000Z\t10
                                2020-01-01T02:00:00.000000Z\t0
                                """);
                assertQuery("SELECT ts, sum(CASE WHEN s IN " + sortSet + " THEN v ELSE 0 END) c FROM tsym SAMPLE BY 1h")
                        .noLeakCheck()
                        .noRandomAccess()
                        .timestamp("ts")
                        .returns("""
                                ts\tc
                                2020-01-01T00:00:00.000000Z\t10
                                2020-01-01T01:00:00.000000Z\t20
                                2020-01-01T02:00:00.000000Z\t0
                                """);
                assertQuery(aggregate + " FROM tsym SAMPLE BY 30m FILL(PREV)")
                        .noLeakCheck()
                        .noRandomAccess()
                        .timestamp("ts")
                        .returns("""
                                ts\tc
                                2020-01-01T00:00:00.000000Z\t10
                                2020-01-01T00:30:00.000000Z\t10
                                2020-01-01T01:00:00.000000Z\t20
                                2020-01-01T01:30:00.000000Z\t20
                                2020-01-01T02:00:00.000000Z\t0
                                """);
                assertQuery(aggregate + " FROM tsym SAMPLE BY 30m FILL(NULL) ALIGN TO FIRST OBSERVATION")
                        .noLeakCheck()
                        .noRandomAccess()
                        .timestamp("ts")
                        .returns("""
                                ts\tc
                                2020-01-01T00:00:00.000000Z\t10
                                2020-01-01T00:30:00.000000Z\tnull
                                2020-01-01T01:00:00.000000Z\t20
                                2020-01-01T01:30:00.000000Z\tnull
                                2020-01-01T02:00:00.000000Z\t0
                                """);
                assertQuery(aggregate + ", count() n FROM tsym SAMPLE BY 30m FILL(PREV, 0) ALIGN TO FIRST OBSERVATION")
                        .noLeakCheck()
                        .noRandomAccess()
                        .timestamp("ts")
                        .returns("""
                                ts\tc\tn
                                2020-01-01T00:00:00.000000Z\t10\t1
                                2020-01-01T00:30:00.000000Z\t10\t0
                                2020-01-01T01:00:00.000000Z\t20\t1
                                2020-01-01T01:30:00.000000Z\t20\t0
                                2020-01-01T02:00:00.000000Z\t0\t1
                                """);
                // SAMPLE BY keeps the bucket timestamp in the first map value; the sub-query's
                // GROUP BY must not replace that value's type with its own INT.
                assertQuery("SELECT ts, s, sum(CASE WHEN v > (SELECT max(v) - 95 FROM tb2) THEN v ELSE 0 END) a"
                        + " FROM tsym SAMPLE BY 30m FILL(NULL) ALIGN TO FIRST OBSERVATION")
                        .noLeakCheck()
                        .noRandomAccess()
                        .timestamp("ts")
                        .returns("""
                                ts\ts\ta
                                2020-01-01T00:00:00.000000Z\t10\t10
                                2020-01-01T00:00:00.000000Z\t20\tnull
                                2020-01-01T00:00:00.000000Z\t7\tnull
                                2020-01-01T00:30:00.000000Z\t10\tnull
                                2020-01-01T00:30:00.000000Z\t20\tnull
                                2020-01-01T00:30:00.000000Z\t7\tnull
                                2020-01-01T01:00:00.000000Z\t10\tnull
                                2020-01-01T01:00:00.000000Z\t20\t20
                                2020-01-01T01:00:00.000000Z\t7\tnull
                                2020-01-01T01:30:00.000000Z\t10\tnull
                                2020-01-01T01:30:00.000000Z\t20\tnull
                                2020-01-01T01:30:00.000000Z\t7\tnull
                                2020-01-01T02:00:00.000000Z\t10\tnull
                                2020-01-01T02:00:00.000000Z\t20\tnull
                                2020-01-01T02:00:00.000000Z\t7\t7
                                """);
                // The outer SAMPLE BY reorders its two fill values for the pruned projection; the
                // sub-query's SAMPLE BY reorders its own fill values in the same list.
                assertQuery("SELECT ts, b, a FROM (SELECT ts, sum(CASE WHEN v > (SELECT a FROM (SELECT rts, max(v) a, count() b"
                        + " FROM tb2 SAMPLE BY 1h FILL(NULL, 7) ALIGN TO FIRST OBSERVATION) LIMIT 1) THEN v ELSE 0 END) a, count() b"
                        + " FROM tsym SAMPLE BY 30m FILL(PREV, 5) ALIGN TO FIRST OBSERVATION)")
                        .noLeakCheck()
                        .noRandomAccess()
                        .timestamp("ts")
                        .returns("""
                                ts\tb\ta
                                2020-01-01T00:00:00.000000Z\t1\t10
                                2020-01-01T00:30:00.000000Z\t5\t10
                                2020-01-01T01:00:00.000000Z\t1\t20
                                2020-01-01T01:30:00.000000Z\t5\t20
                                2020-01-01T02:00:00.000000Z\t1\t7
                                """);
            }
        });
    }

    @Test
    public void testGroupByCursorSubQueryInSampleByFillLinearReportsErrorPosition() throws Exception {
        // The sub-query's own GROUP BYs must not leave their aggregate positions in the list the
        // FILL(LINEAR) factory reads its error position from.
        assertMemoryLeak(() -> {
            createCursorSubQueryTables();
            execute("CREATE TABLE tsx (ts TIMESTAMP, v INT, t2 TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final String subQuery = "(SELECT max(k) FROM (SELECT c1 k, first(v) f FROM tb2 GROUP BY c1))";
            final String sumFirst = "SELECT ts, sum(CASE WHEN v > " + subQuery + " THEN v ELSE 0 END) a, first(t2) f"
                    + " FROM tsx SAMPLE BY 30m FILL(LINEAR)";
            final String firstFirst = "SELECT ts, first(t2) f, sum(CASE WHEN v > " + subQuery + " THEN v ELSE 0 END) a"
                    + " FROM tsx SAMPLE BY 30m FILL(LINEAR)";
            for (boolean isParallel : new boolean[]{true, false}) {
                sqlExecutionContext.setParallelGroupByEnabled(isParallel);
                assertQuery(sumFirst).noLeakCheck().fails(sumFirst.indexOf("first(t2)"), "Unsupported interpolation type: TIMESTAMP");
                assertQuery(firstFirst).noLeakCheck().fails(firstFirst.indexOf("first(t2)"), "Unsupported interpolation type: TIMESTAMP");
            }
        });
    }

    @Test
    public void testGroupByCursorSubQueryInSampleByReportsErrorPosition() throws Exception {
        // The sub-query's own GROUP BY must not leave its function positions in the list the SAMPLE BY
        // fill factory reads its error position from.
        assertMemoryLeak(() -> {
            createCursorSubQueryTables();
            final String query = "SELECT ts, sum(CASE WHEN v > (SELECT max(k) FROM (SELECT c1 k, first(v) f FROM tb2 GROUP BY c1))"
                    + " THEN v ELSE 0 END) a, first(s) f FROM tsym SAMPLE BY 30m FILL(5, 5) ALIGN TO FIRST OBSERVATION";
            for (boolean isParallel : new boolean[]{true, false}) {
                sqlExecutionContext.setParallelGroupByEnabled(isParallel);
                assertQuery(query).noLeakCheck().fails(query.lastIndexOf("5)"), "fill value of type INT cannot fill column of type SYMBOL");
            }
        });
    }

    @Test
    public void testGroupByCursorSubQueryInWhereOfVectorizedGroupBy() throws Exception {
        // The vectorized GROUP BY clears its key lists before it generates its base query. A scalar
        // sub-query in the WHERE clause, compiled as an interval bound, runs a vectorized GROUP BY of
        // its own and must not leave its key in the outer GROUP BY's key lists.
        assertMemoryLeak(() -> {
            createCursorSubQueryTables();
            execute("CREATE TABLE tsym2 (s SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO tsym2 VALUES ('a', '2020-01-01T00:20'), ('b', '2020-01-01T01:20')");
            // Each sub-query returns 2020-01-01T00:20; the sub-query's vectorized GROUP BY has an INT
            // key, a SYMBOL key and an hour() key, respectively.
            final String intKeyWhere = " FROM tsym WHERE ts > (SELECT m FROM (SELECT c1, min(rts) m FROM tb2 GROUP BY c1) ORDER BY c1 LIMIT 1)";
            final String symbolKeyWhere = " FROM tsym WHERE ts > (SELECT m FROM (SELECT s, min(ts) m FROM tsym2 GROUP BY s) ORDER BY s LIMIT 1)";
            final String hourKeyWhere = " FROM tsym WHERE ts > (SELECT m FROM (SELECT hour(rts) h, min(rts) m FROM tb2 GROUP BY h) ORDER BY h LIMIT 1)";
            final String intKeyResult = """
                    v\tc
                    7\t1
                    20\t1
                    """;
            for (boolean isParallel : new boolean[]{true, false}) {
                sqlExecutionContext.setParallelGroupByEnabled(isParallel);
                assertQuery("SELECT v, count() c" + intKeyWhere + " GROUP BY v ORDER BY v")
                        .noLeakCheck()
                        .expectSize()
                        .returns(intKeyResult);
                assertQuery("SELECT count() c, sum(v) sv" + intKeyWhere)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                c\tsv
                                2\t27
                                """);
                // the key types of the two GROUP BYs differ
                assertQuery("SELECT v, count() c" + symbolKeyWhere + " GROUP BY v ORDER BY v")
                        .noLeakCheck()
                        .expectSize()
                        .returns(intKeyResult);
                assertQuery("SELECT s, count() c" + intKeyWhere + " GROUP BY s ORDER BY s")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                s\tc
                                20\t1
                                7\t1
                                """);
                // one of the two GROUP BYs groups by hour()
                assertQuery("SELECT v, count() c" + hourKeyWhere + " GROUP BY v ORDER BY v")
                        .noLeakCheck()
                        .expectSize()
                        .returns(intKeyResult);
                assertQuery("SELECT hour(ts) h, count() c" + intKeyWhere + " GROUP BY h ORDER BY h")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                h\tc
                                1\t1
                                2\t1
                                """);
            }
        });
    }

    @Test
    public void testGroupByCursorSubQueryNestedInAggregateArgument() throws Exception {
        // The aggregate argument holds a cursor sub-query whose own GROUP BY holds a second cursor
        // sub-query in a key or in an aggregate argument. SqlCodeGenerator generates the second
        // sub-query two generate() calls deep, while both GROUP BYs above it assemble their functions.
        // Each of them must get its own key and value types back, not those of the hash join below.
        assertMemoryLeak(() -> {
            createCursorSubQueryTables();
            final String hashJoinSet = "(SELECT r.c1::SYMBOL FROM tb2 r JOIN tc2 n ON n.cts = r.rts)";
            final String intHashJoinSet = "(SELECT p.s FROM tsym p JOIN tb2 r ON r.c1 = p.v)";
            // s IN ('10', '20', '30') splits tsym into two groups, their first symbols are '10' and '7'
            final String functionKeySet = "(SELECT first(q.s) FROM tsym q GROUP BY q.s IN " + hashJoinSet + ")";
            // one group per row, the sums for '10', '20' and '7' are 10, 20 and 0
            final String columnKeySet = "(SELECT sum(CASE WHEN q.s IN " + intHashJoinSet + " THEN q.v ELSE 0 END)::SYMBOL FROM tsym q GROUP BY q.ts)";
            for (boolean isParallel : new boolean[]{true, false}) {
                sqlExecutionContext.setParallelGroupByEnabled(isParallel);
                assertQuery("SELECT count() c, sum(CASE WHEN s IN " + functionKeySet + " THEN v ELSE 0 END) sv FROM tsym")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                c\tsv
                                3\t17
                                """);
                assertQuery("SELECT v, sum(CASE WHEN s IN " + functionKeySet + " THEN 1 ELSE 0 END) n FROM tsym GROUP BY v ORDER BY v")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                v\tn
                                7\t1
                                10\t1
                                20\t0
                                """);
                assertQuery("SELECT v, sum(CASE WHEN s IN " + columnKeySet + " THEN 1 ELSE 0 END) n FROM tsym GROUP BY v ORDER BY v")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                v\tn
                                7\t0
                                10\t1
                                20\t1
                                """);
                // the scalar sub-query returns (10 + 20 + 0) / 2
                assertQuery("SELECT s, sum(CASE WHEN v > (SELECT sum(CASE WHEN r.c1::SYMBOL IN " + intHashJoinSet + " THEN r.c1 ELSE 0 END) / 2 FROM tb2 r)"
                        + " THEN v ELSE 0 END) a FROM tsym GROUP BY s ORDER BY s")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                s\ta
                                10\t0
                                20\t20
                                7\t0
                                """);
            }
        });
    }

    @Test
    public void testGroupByCursorSubQueryNestedInHorizonJoin() throws Exception {
        // HORIZON JOIN assembles its GROUP BY functions over the join. A cursor sub-query in a key or
        // an aggregate argument runs a GROUP BY that holds a second cursor sub-query. Neither of the
        // two may change the key and value types of the map above it.
        assertMemoryLeak(() -> {
            createCursorSubQueryTables();
            execute("CREATE TABLE tsym2 (s SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO tsym2 VALUES ('a', '2020-01-01T00:20'), ('b', '2020-01-01T01:20')");
            final String hashJoinSet = "(SELECT r.c1::SYMBOL FROM tb2 r JOIN tc2 n ON n.cts = r.rts)";
            final String intHashJoinSet = "(SELECT p.s FROM tsym p JOIN tb2 r ON r.c1 = p.v)";
            // s IN ('10', '20', '30') splits tsym into two groups, their first symbols are '10' and '7'
            final String functionKeySet = "(SELECT first(q.s) FROM tsym q GROUP BY q.s IN " + hashJoinSet + ")";
            // one group per row, the sums for '10', '20' and '7' are 10, 20 and 0
            final String columnKeySet = "(SELECT sum(CASE WHEN q.s IN " + intHashJoinSet + " THEN q.v ELSE 0 END)::SYMBOL FROM tsym q GROUP BY q.ts)";
            final String horizon = " FROM tsym AS t HORIZON JOIN tsym2 AS p ON (t.s = p.s) RANGE FROM 0s TO 2s STEP 1s AS h";
            for (boolean isParallel : new boolean[]{true, false}) {
                sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
                assertQuery("SELECT h.offset / 1_000_000 k, sum(CASE WHEN t.s IN " + functionKeySet + " THEN t.v ELSE 0 END) c" + horizon + " ORDER BY k")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                k\tc
                                0\t17
                                1\t17
                                2\t17
                                """);
                assertQuery("SELECT t.s IN " + functionKeySet + " k, count() c, sum(t.v) sv" + horizon + " ORDER BY k")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                k\tc\tsv
                                false\t3\t60
                                true\t6\t51
                                """);
                assertQuery("SELECT t.s IN " + columnKeySet + " k, count() c, sum(t.v) sv" + horizon + " ORDER BY k")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                k\tc\tsv
                                false\t3\t21
                                true\t6\t90
                                """);
            }
        });
    }

    @Test
    public void testGroupByCursorSubQueryNestedInKey() throws Exception {
        // The GROUP BY key holds a cursor sub-query whose own GROUP BY holds a second cursor sub-query
        // in a key or in an aggregate argument. SqlCodeGenerator generates the second sub-query two
        // generate() calls deep; its hash join or sort must not leave its key types, value types or
        // sort columns in the map layout and key column filter of either GROUP BY above it.
        assertMemoryLeak(() -> {
            createCursorSubQueryTables();
            final String hashJoinSet = "(SELECT r.c1::SYMBOL FROM tb2 r JOIN tc2 n ON n.cts = r.rts)";
            final String intHashJoinSet = "(SELECT p.s FROM tsym p JOIN tb2 r ON r.c1 = p.v)";
            final String sortSet = "(SELECT c1::SYMBOL FROM tb2 ORDER BY c1 DESC)";
            final String hashJoinScalar = "(SELECT r.rts FROM tb2 r JOIN tc2 n ON n.cts = r.rts ORDER BY r.rts LIMIT 1)";
            for (boolean isParallel : new boolean[]{true, false}) {
                sqlExecutionContext.setParallelGroupByEnabled(isParallel);
                // s IN ('10', '20', '30') splits tsym into two groups, their first symbols are '10' and '7'
                assertQuery("SELECT s IN (SELECT first(q.s) FROM tsym q GROUP BY q.s IN " + hashJoinSet + ") k, count() c, sum(v) sv"
                        + " FROM tsym GROUP BY k ORDER BY k")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                k\tc\tsv
                                false\t1\t20
                                true\t2\t17
                                """);
                // ts > 2020-01-01T00:20 splits tsym into two groups, their first symbols are '10' and '20'
                assertQuery("SELECT s IN (SELECT first(q.s) FROM tsym q GROUP BY q.ts > " + hashJoinScalar + ") k, count() c, sum(v) sv"
                        + " FROM tsym GROUP BY k ORDER BY k")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                k\tc\tsv
                                false\t1\t7
                                true\t2\t30
                                """);
                assertQuery("SELECT s, s IN (SELECT first(q.s) FROM tsym q GROUP BY q.s IN " + sortSet + ") k, count() c"
                        + " FROM tsym GROUP BY s, k ORDER BY s")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                s\tk\tc
                                10\ttrue\t1
                                20\tfalse\t1
                                7\ttrue\t1
                                """);
                // the scalar sub-query returns 10 + 20 + 0 - 15
                assertQuery("SELECT v > (SELECT sum(CASE WHEN q.s IN " + hashJoinSet + " THEN q.v ELSE 0 END) - 15 FROM tsym q) k, count() c, sum(v) sv"
                        + " FROM tsym GROUP BY k ORDER BY k")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                k\tc\tsv
                                false\t2\t17
                                true\t1\t20
                                """);
                // one group per row, the sums for '10', '20' and '7' are 10, 20 and 0
                assertQuery("SELECT s IN (SELECT sum(CASE WHEN q.s IN " + intHashJoinSet + " THEN q.v ELSE 0 END)::SYMBOL FROM tsym q GROUP BY q.ts) k,"
                        + " count() c, sum(v) sv FROM tsym GROUP BY k ORDER BY k")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                k\tc\tsv
                                false\t1\t7
                                true\t2\t30
                                """);
            }
        });
    }

    @Test
    public void testGroupByCursorSubQueryNestedInSampleBy() throws Exception {
        // SAMPLE BY, with and without the GROUP BY rewrite, holds a cursor sub-query whose own GROUP BY
        // holds a second cursor sub-query. Without the rewrite, SAMPLE BY puts the bucket timestamp or
        // the FILL(LINEAR) gap flag in the first map value before it assembles its functions, so the
        // three levels have three different map layouts and each must build its map from its own.
        assertMemoryLeak(() -> {
            createCursorSubQueryTables();
            final String hashJoinSet = "(SELECT r.c1::SYMBOL FROM tb2 r JOIN tc2 n ON n.cts = r.rts)";
            final String intHashJoinSet = "(SELECT p.s FROM tsym p JOIN tb2 r ON r.c1 = p.v)";
            final String hashJoinScalar = "(SELECT r.rts FROM tb2 r JOIN tc2 n ON n.cts = r.rts ORDER BY r.rts LIMIT 1)";
            // s IN ('10', '20', '30') splits tsym into two groups, their first symbols are '10' and '7'
            final String functionKeySet = "(SELECT first(q.s) FROM tsym q GROUP BY q.s IN " + hashJoinSet + ")";
            // ts > 2020-01-01T00:20 splits tsym into two groups, their first symbols are '10' and '20'
            final String scalarKeySet = "(SELECT first(q.s) FROM tsym q GROUP BY q.ts > " + hashJoinScalar + ")";
            final String aggregate = "SELECT ts, sum(CASE WHEN s IN " + functionKeySet + " THEN v ELSE 0 END) a";
            for (boolean isParallel : new boolean[]{true, false}) {
                sqlExecutionContext.setParallelGroupByEnabled(isParallel);
                // the sub-queries read joins of tables, which yield the same rows on every evaluation, so the
                // aggregate is stable and the SAMPLE BY streams its buckets
                assertQuery(aggregate + " FROM tsym SAMPLE BY 1h")
                        .noLeakCheck()
                        .noRandomAccess()
                        .timestamp("ts")
                        .returns("""
                                ts\ta
                                2020-01-01T00:00:00.000000Z\t10
                                2020-01-01T01:00:00.000000Z\t0
                                2020-01-01T02:00:00.000000Z\t7
                                """);
                assertQuery(aggregate + " FROM tsym SAMPLE BY 30m FILL(NULL) ALIGN TO FIRST OBSERVATION")
                        .noLeakCheck()
                        .noRandomAccess()
                        .timestamp("ts")
                        .returns("""
                                ts\ta
                                2020-01-01T00:00:00.000000Z\t10
                                2020-01-01T00:30:00.000000Z\tnull
                                2020-01-01T01:00:00.000000Z\t0
                                2020-01-01T01:30:00.000000Z\tnull
                                2020-01-01T02:00:00.000000Z\t7
                                """);
                assertQuery("SELECT ts, s, sum(CASE WHEN s IN " + functionKeySet + " THEN v ELSE 0 END) a"
                        + " FROM tsym SAMPLE BY 1h FILL(NULL) ALIGN TO FIRST OBSERVATION")
                        .noLeakCheck()
                        .noRandomAccess()
                        .timestamp("ts")
                        .returns("""
                                ts\ts\ta
                                2020-01-01T00:00:00.000000Z\t10\t10
                                2020-01-01T00:00:00.000000Z\t20\tnull
                                2020-01-01T00:00:00.000000Z\t7\tnull
                                2020-01-01T01:00:00.000000Z\t10\tnull
                                2020-01-01T01:00:00.000000Z\t20\t0
                                2020-01-01T01:00:00.000000Z\t7\tnull
                                2020-01-01T02:00:00.000000Z\t10\tnull
                                2020-01-01T02:00:00.000000Z\t20\tnull
                                2020-01-01T02:00:00.000000Z\t7\t7
                                """);
                assertQuery("SELECT ts, sum(CASE WHEN s IN " + scalarKeySet + " THEN v ELSE 0 END) a FROM tsym SAMPLE BY 30m FILL(LINEAR)")
                        .noLeakCheck()
                        .expectSize()
                        .timestamp("ts")
                        .returns("""
                                ts\ta
                                2020-01-01T00:00:00.000000Z\t10
                                2020-01-01T00:30:00.000000Z\t15
                                2020-01-01T01:00:00.000000Z\t20
                                2020-01-01T01:30:00.000000Z\t10
                                2020-01-01T02:00:00.000000Z\t0
                                """);
                // Here the SAMPLE BY is the middle level. Its aggregate argument holds the hash join,
                // and the GROUP BY key compares v with its first bucket, the c1 of the tb2 row at 00:20.
                assertQuery("SELECT v > (SELECT a FROM (SELECT rts, sum(CASE WHEN c1::SYMBOL IN " + intHashJoinSet + " THEN c1 ELSE 0 END) a"
                        + " FROM tb2 SAMPLE BY 1h FILL(NULL) ALIGN TO FIRST OBSERVATION) LIMIT 1) k, count() c, sum(v) sv FROM tsym GROUP BY k ORDER BY k")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                k\tc\tsv
                                false\t2\t17
                                true\t1\t20
                                """);
            }
        });
    }

    @Test
    public void testGroupByCursorSubQueryNestedInWhereOfVectorizedGroupBy() throws Exception {
        // The vectorized GROUP BY clears its key lists before it generates its base query. The
        // sub-query runs a vectorized GROUP BY whose WHERE clause holds a second scalar sub-query
        // with a vectorized GROUP BY of its own, so the key lists of two callers are in flight when
        // SqlCodeGenerator generates the innermost one. The parallel GROUP BY stays on because only
        // that path vectorizes.
        assertMemoryLeak(() -> {
            createCursorSubQueryTables();
            // 2020-01-01T00:20, the vectorized GROUP BY has an INT key
            final String innerScalar = "(SELECT m FROM (SELECT v, min(cts) m FROM tc2 GROUP BY v) ORDER BY m LIMIT 1)";
            // Each sub-query reads the tb2 rows after 00:20. The first two return 2020-01-01T01:20,
            // their vectorized GROUP BY has an INT key and an hour() key, respectively. The third one
            // returns '20' and '30'.
            final String intKeyScalar = "(SELECT m FROM (SELECT c1, min(rts) m FROM tb2 WHERE rts > " + innerScalar + " GROUP BY c1) ORDER BY c1 LIMIT 1)";
            final String hourKeyScalar = "(SELECT m FROM (SELECT hour(rts) h, min(rts) m FROM tb2 WHERE rts > " + innerScalar + " GROUP BY h) ORDER BY h LIMIT 1)";
            final String intKeySet = "(SELECT m::SYMBOL FROM (SELECT v, max(c1) m FROM tb2 WHERE rts > " + innerScalar + " GROUP BY v))";
            final String vectorized = "vectorized: true";
            sqlExecutionContext.setParallelGroupByEnabled(true);
            assertQuery("SELECT v, count() c FROM tsym WHERE ts < " + intKeyScalar + " GROUP BY v ORDER BY v")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining(vectorized)
                    .withBatchPlanContaining("Group By", "Interval Scan", "Subquery #2", "Subquery #1")
                    .returns("""
                            v\tc
                            10\t1
                            20\t1
                            """);
            assertQuery("SELECT count() c, sum(v) sv FROM tsym WHERE ts < " + intKeyScalar)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining(vectorized)
                    .withBatchPlanContaining("Group By", "Interval Scan", "Subquery #2", "Subquery #1")
                    .returns("""
                            c\tsv
                            2\t30
                            """);
            // the key types of the three GROUP BYs differ
            assertQuery("SELECT s, count() c FROM tsym WHERE ts < " + hourKeyScalar + " GROUP BY s ORDER BY s")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining(vectorized)
                    .withBatchPlanContaining("Group By", "Interval Scan", "Subquery #2", "Subquery #1")
                    .returns("""
                            s\tc
                            10\t1
                            20\t1
                            """);
            assertQuery("SELECT hour(ts) h, count() c FROM tsym WHERE ts < " + intKeyScalar + " GROUP BY h ORDER BY h")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining(vectorized)
                    .withBatchPlanContaining("Group By", "Interval Scan", "Subquery #2", "Subquery #1")
                    .returns("""
                            h\tc
                            0\t1
                            1\t1
                            """);
            // The outer queries below do not vectorize; the sub-query in their WHERE clause, key or
            // aggregate argument does.
            assertQuery("SELECT ts, count() c FROM tsym WHERE ts < " + intKeyScalar + " SAMPLE BY 1h")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tc
                            2020-01-01T00:00:00.000000Z\t1
                            2020-01-01T01:00:00.000000Z\t1
                            """);
            assertQuery("SELECT s IN " + intKeySet + " k, count() c, sum(v) sv FROM tsym GROUP BY k ORDER BY k")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining(vectorized)
                    .withBatchPlanContaining("Group By", "Subquery #2", "Subquery #1")
                    .returns("""
                            k\tc\tsv
                            false\t2\t17
                            true\t1\t20
                            """);
            assertQuery("SELECT v, sum(CASE WHEN s IN " + intKeySet + " THEN 1 ELSE 0 END) n FROM tsym GROUP BY v ORDER BY v")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining(vectorized)
                    .withBatchPlanContaining("Group By", "Subquery #2", "Subquery #1")
                    .returns("""
                            v\tn
                            7\t0
                            10\t0
                            20\t1
                            """);
        });
    }

    @Test
    public void testGroupByCursorSubQueryOverHashJoin() throws Exception {
        // A GROUP BY over a hash join with a cursor sub-query in a key or an aggregate argument, with
        // and without the fused hash join GROUP BY.
        assertMemoryLeak(() -> {
            createCursorSubQueryTables();
            final String hashJoinSet = "(SELECT r.c1::SYMBOL FROM tb2 r JOIN tc2 n ON n.cts = r.rts)";
            final String hashJoinScalar = "(SELECT r.rts FROM tb2 r JOIN tc2 n ON n.cts = r.rts ORDER BY r.rts LIMIT 1)";
            final String from = " FROM tb2 r JOIN tc2 n ON n.v = r.v";
            for (boolean isFusedEnabled : new boolean[]{true, false}) {
                sqlExecutionContext.setParallelHashJoinGroupByEnabled(isFusedEnabled);
                for (boolean isParallel : new boolean[]{true, false}) {
                    sqlExecutionContext.setParallelGroupByEnabled(isParallel);
                    assertQuery("SELECT r.rts > " + hashJoinScalar + " k, count() c" + from + " GROUP BY k ORDER BY k")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    k\tc
                                    false\t1
                                    true\t2
                                    """);
                    assertQuery("SELECT sum(CASE WHEN r.c1::SYMBOL IN " + hashJoinSet + " THEN 1 ELSE 0 END) c" + from)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("""
                                    c
                                    3
                                    """);
                    assertQuery("SELECT n.v, sum(CASE WHEN r.c1 > (SELECT r.c1 FROM tb2 r JOIN tc2 n ON n.cts = r.rts ORDER BY r.c1 LIMIT 1)"
                            + " THEN 1 ELSE 0 END) c" + from + " GROUP BY n.v ORDER BY n.v")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    v\tc
                                    0\t1
                                    5\t0
                                    100\t1
                                    """);
                }
            }
        });
    }

    @Test
    public void testGroupByCursorSubQueryWorkerCopiesStartLean() throws Exception {
        // A parallel GROUP BY compiles a sub-query in a key, an aggregate argument or a filter
        // again for each worker's copy of the function or filter that holds it. The copy takes the
        // sub-query's result over from the function it copies, so the plans its compile generates
        // never run, and their vectorized GROUP BYs start with the hash tables a run leaves
        // behind, whatever the configured capacity. The memory the plans hold once a cursor has
        // run and closed is then the same at the default capacity and at a large one.
        assertMemoryLeak(() -> {
            createCursorSubQueryTables();
            final String innerScalar = "(SELECT m FROM (SELECT v, min(cts) m FROM tc2 GROUP BY v) ORDER BY m LIMIT 1)";
            final String intKeySet = "(SELECT m::SYMBOL FROM (SELECT v, max(c1) m FROM tb2 WHERE rts > " + innerScalar + " GROUP BY v))";
            final String[] queries = {
                    "SELECT s IN " + intKeySet + " k, count() c, sum(v) sv FROM tsym GROUP BY k ORDER BY k",
                    "SELECT v, sum(CASE WHEN s IN " + intKeySet + " THEN 1 ELSE 0 END) n FROM tsym GROUP BY v ORDER BY v",
                    "SELECT count() c, sum(v) sv FROM tsym WHERE s IN " + intKeySet,
            };
            final String[] expected = {
                    """
                    k\tc\tsv
                    false\t2\t17
                    true\t1\t20
                    """,
                    """
                    v\tn
                    7\t0
                    10\t0
                    20\t1
                    """,
                    """
                    c\tsv
                    1\t20
                    """,
            };
            final int[] capacities = {1024, 65_536};
            final SqlExecutionContext context = TestUtils.createSqlExecutionCtx(engine, 4);
            context.setParallelGroupByEnabled(true);
            context.setParallelFilterEnabled(true);
            final StringSink sink = new StringSink();
            for (int i = 0; i < queries.length; i++) {
                final long[] held = new long[capacities.length];
                for (int c = 0; c < capacities.length; c++) {
                    setProperty(PropertyKey.CAIRO_SQL_GROUPBY_MAP_CAPACITY, capacities[c]);
                    final long before = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_ROSTI);
                    try (RecordCursorFactory factory = select(queries[i], context)) {
                        sink.clear();
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            println(factory.getMetadata(), cursor, sink);
                        }
                        TestUtils.assertEquals(queries[i], expected[i], sink);
                        held[c] = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_ROSTI) - before;
                    }
                }
                Assert.assertEquals(queries[i], held[0], held[1]);
            }
        });
    }

    @Test
    public void testGroupByDuplicateColumn() throws Exception {
        assertQuery("select key1 as k1, key2 as k2, count(*) from t group by k2, k1, k2 order by 1, 2")
                .ddl("create table t as ( select x%2 key1, x%4 key2, x as value from long_sequence(10));")
                .expectSize()
                .returns("""
                        k1\tk2\tcount
                        0\t0\t2
                        0\t2\t3
                        1\t1\t3
                        1\t3\t2
                        """);
    }

    @Test
    public void testGroupByEqualityReadByCase() throws Exception {
        // CASE WHEN x = 5 repeats the key x = 5, as in PostgreSQL. One row has x = 5, five do not, one of them NULL.
        assertMemoryLeak(() -> {
            createHavingTable();
            final String zeroAndOne = """
                    q\tc
                    0\t5
                    1\t1
                    """;
            assertQuery("SELECT CASE WHEN x = 5 THEN 1 ELSE 0 END q, count() c FROM t GROUP BY x = 5 ORDER BY q")
                    .noLeakCheck()
                    .expectSize()
                    .returns(zeroAndOne);
            assertQuery("SELECT CASE WHEN 5 = x THEN 1 ELSE 0 END q, count() c FROM t GROUP BY x = 5 ORDER BY q")
                    .noLeakCheck()
                    .expectSize()
                    .returns(zeroAndOne);
            assertQuery("SELECT CASE WHEN x = 5 THEN 1 ELSE 0 END q, count() c FROM t GROUP BY 5 = x ORDER BY q")
                    .noLeakCheck()
                    .expectSize()
                    .returns(zeroAndOne);
            // CASE x WHEN 5 abbreviates CASE WHEN x = 5
            assertQuery("SELECT CASE x WHEN 5 THEN 1 ELSE 0 END q, count() c FROM t GROUP BY x = 5 ORDER BY q")
                    .noLeakCheck()
                    .expectSize()
                    .returns(zeroAndOne);
            assertQuery("SELECT CASE x % 3 WHEN 2 THEN 1 ELSE 0 END q, count() c FROM t GROUP BY x % 3 = 2 ORDER BY q")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            q\tc
                            0\t4
                            1\t2
                            """);
            final String nullAndOne = """
                    q\tc
                    null\t5
                    1\t1
                    """;
            assertQuery("SELECT CASE WHEN x = 5 THEN 1 END q, count() c FROM t GROUP BY x = 5 ORDER BY q")
                    .noLeakCheck()
                    .expectSize()
                    .returns(nullAndOne);
            assertQuery("SELECT CASE x WHEN 5 THEN 1 END q, count() c FROM t GROUP BY x = 5 ORDER BY q")
                    .noLeakCheck()
                    .expectSize()
                    .returns(nullAndOne);
            assertQuery("SELECT CASE WHEN x = NULL THEN 1 ELSE 0 END q, count() c FROM t GROUP BY x = NULL ORDER BY q")
                    .noLeakCheck()
                    .expectSize()
                    .returns(zeroAndOne);
            assertQuery("SELECT CASE WHEN x = 5 THEN 5 WHEN x = 7 THEN 7 ELSE 0 END q, count() c FROM t GROUP BY x = 5, x = 7 ORDER BY q")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            q\tc
                            0\t4
                            5\t1
                            7\t1
                            """);
            // the ORDER BY and DISTINCT of the block read the same CASE, and a branch reads an aggregate
            assertQuery("SELECT count() c FROM t GROUP BY x = 5 ORDER BY CASE WHEN x = 5 THEN 0 ELSE 1 END")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            c
                            1
                            5
                            """);
            assertQuery("SELECT DISTINCT CASE WHEN x = 5 THEN 1 ELSE 0 END q FROM t GROUP BY x = 5, sym ORDER BY CASE WHEN x = 5 THEN 1 ELSE 0 END DESC")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            q
                            1
                            0
                            """);
            assertQuery("SELECT 1 + CASE WHEN x = 5 THEN sum(CASE WHEN x = 5 THEN 10 ELSE 0 END) ELSE count() END q FROM t GROUP BY x = 5 ORDER BY q")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            q
                            6
                            11
                            """);
            // a CASE that is a key itself, and one over a key column, read the key
            assertQuery("SELECT CASE WHEN x = 5 THEN 1 ELSE 0 END q, x = 5 k FROM t GROUP BY CASE WHEN x = 5 THEN 1 ELSE 0 END, x = 5 ORDER BY q")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            q\tk
                            0\tfalse
                            1\ttrue
                            """);
            assertQuery("SELECT x, CASE WHEN x = 5 THEN 1 ELSE 0 END q FROM t WHERE x > 3 GROUP BY x ORDER BY x")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\tq
                            5\t1
                            7\t0
                            """);
            // a CASE over a grouped value looks the value up, whatever conditions the block also groups by
            final String grouped = "SELECT x, CASE x WHEN 1 THEN 'one' WHEN 5 THEN 'five' ELSE 'other' END q FROM t GROUP BY x";
            assertQuery(grouped + ", x = 5")
                    .noLeakCheck()
                    .withBatchPlanContaining("columns: [x, switch(x, 1, 'one', 5, 'five', 'other') AS q]")
                    .assertsPlanContaining("functions: [x,case(['one','five','other',x])]");
            assertSqlCursors(grouped + " ORDER BY x", grouped + ", x = 5 ORDER BY x");
            final String computed = "SELECT x, CASE x % 3 WHEN 2 THEN 1 ELSE 0 END q FROM t GROUP BY x";
            assertQuery(computed + ", x % 3 = 2")
                    .noLeakCheck()
                    .withBatchPlanContaining("columns: [x, switch(x % 3, 2, 1, 0) AS q]")
                    .assertsPlanContaining("functions: [x,case([1,0,x%3])]");
            assertSqlCursors(computed + " ORDER BY x", computed + ", x % 3 = 2 ORDER BY x");
            assertQuery("SELECT CASE x WHEN 5 THEN 1 WHEN 5 THEN 2 END q FROM t GROUP BY x, x = 5")
                    .noLeakCheck()
                    .fails(33, "duplicate branch");
            execute("CREATE TABLE chars (c CHAR)");
            execute("INSERT INTO chars VALUES (NULL), ('a')");
            final String groupedChar = "SELECT c, CASE c WHEN '' THEN 'empty' ELSE 'other' END q FROM chars GROUP BY c";
            assertSqlCursors(groupedChar + " ORDER BY c", groupedChar + ", c = '' ORDER BY c");
            // and so does a CASE over a column of the outer row
            execute("CREATE TABLE o (id INT)");
            execute("INSERT INTO o VALUES (1), (2)");
            assertQuery("SELECT o.id, d.q, d.c FROM o JOIN LATERAL (SELECT CASE id WHEN 1 THEN 'one' ELSE 'other' END q, count() c FROM t GROUP BY id = 1) d ORDER BY o.id")
                    .noLeakCheck()
                    .returns("""
                            id\tq\tc
                            1\tone\t6
                            2\tother\t6
                            """);
            // a condition that no key spells reads its column, which the block does not group
            assertQuery("SELECT CASE WHEN x = 5 THEN 1 WHEN x = 6 THEN 2 END q FROM t GROUP BY x = 5")
                    .noLeakCheck()
                    .fails(17, "column must appear in GROUP BY clause or aggregate function");
            assertQuery("SELECT CASE WHEN x = 6 THEN 1 ELSE 0 END q FROM t GROUP BY 5 = x")
                    .noLeakCheck()
                    .fails(17, "column must appear in GROUP BY clause or aggregate function");
            assertQuery("SELECT CASE WHEN x = 6 THEN 1 ELSE 0 END q FROM t GROUP BY x = 5")
                    .noLeakCheck()
                    .fails(17, "column must appear in GROUP BY clause or aggregate function");
            // but in HAVING its name reads the select alias, here the count, next to the condition that is a key
            for (String conditions : new String[]{
                    "CASE WHEN x = 7 THEN true WHEN x = 5 THEN false ELSE false END",
                    "CASE x WHEN 5 THEN false WHEN 7 THEN true END"
            }) {
                assertQuery("SELECT x = 7 k, count() x FROM t GROUP BY x = 7 HAVING " + conditions)
                        .noLeakCheck()
                        .returns("""
                                k\tx
                                true\t1
                                """);
            }
            assertQuery("SELECT x = 7 k, count() x FROM t GROUP BY x = 7 HAVING CASE WHEN 5 = x THEN true WHEN x = 7 THEN false END")
                    .noLeakCheck()
                    .returns("""
                            k\tx
                            false\t5
                            """);
        });
    }

    @Test
    public void testGroupByExpressionAndLiteral() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, rnd.nextInt(4));

        assertMemoryLeak(() -> {
            execute("create table t as (" +
                    "    select 1 as l, 'a' as s " +
                    "    union all " +
                    "    select 1, 'a' )");

            String query = "select l, s, l+1 from t group by l+1,s, l, l+2";
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Projection     |       |       1 |
                            |  1 | └─Group By     |       |       1 |
                            |  2 |   └─Table Scan | t     |       1 |
                            -----------------------------------------
                            
                              0 - columns: [l, s, column]
                              1 - keys: [l + 1 AS column, s, l, l + 2 AS column1]
                                  values: []
                            """)
                    .assertsPlan("""
                            SelectedRecord
                                Async Group By workers: 1
                                  keys: [column,s,l,column1]
                                  keyFunctions: [l+1,l+2]
                                  filter: null
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t
                            """);

            assertQuery(query)
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            l\ts\tcolumn
                            1\ta\t2
                            """);
        });
    }

    @Test
    public void testGroupByExpressionKeyOnJoinWithSharedColumnName() throws Exception {
        // An explicit GROUP BY that names an expression key by alias or position used to fail
        // with "Ambiguous column" when the expression read a column that both joined tables
        // carry, however qualified: emitting the key's literals stripped the table prefixes
        // from the projection column's AST, which the GROUP BY key shared.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (sym SYMBOL, k INT, c1 DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE b (sym SYMBOL, k INT, c1 DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO a VALUES
                        ('x', 1, 1.5, '2024-01-01T00:00'),
                        ('y', 1, 2.5, '2024-01-01T01:00'),
                        ('x', 2, 3.5, '2024-01-01T02:00'),
                        ('y', 3, 4.5, '2024-01-01T03:00')
                    """);
            execute("""
                    INSERT INTO b VALUES
                        ('x', 1, 10.0, '2024-01-01T00:30'),
                        ('y', 2, 20.0, '2024-01-01T01:30'),
                        ('x', 2, 20.0, '2024-01-01T02:30'),
                        ('y', 4, 40.0, '2024-01-01T03:30')
                    """);
            final String[] joins = {"JOIN", "LEFT JOIN", "RIGHT JOIN"};
            final String[] arithmeticKeyResults = {
                    """
                    e0\tc
                    20.0\t2
                    40.0\t2
                    """,
                    """
                    e0\tc
                    null\t1
                    20.0\t2
                    40.0\t2
                    """,
                    """
                    e0\tc
                    20.0\t2
                    40.0\t2
                    80.0\t1
                    """
            };
            final String[] functionKeyResults = {
                    """
                    e0\tk\tc
                    X\t1\t2
                    X\t2\t1
                    Y\t2\t1
                    """,
                    """
                    e0\tk\tc
                    \t3\t1
                    X\t1\t2
                    X\t2\t1
                    Y\t2\t1
                    """,
                    """
                    e0\tk\tc
                    X\t1\t2
                    X\t2\t1
                    Y\tnull\t1
                    Y\t2\t1
                    """
            };
            for (boolean isFusedEnabled : new boolean[]{true, false}) {
                sqlExecutionContext.setParallelHashJoinGroupByEnabled(isFusedEnabled);
                for (int i = 0; i < joins.length; i++) {
                    for (String input : new String[]{"b", "(SELECT * FROM b)"}) {
                        final String from = " FROM a l " + joins[i] + ' ' + input + " r ON l.k = r.k";
                        for (String key : new String[]{"e0", "1"}) {
                            assertQuery("SELECT (r.c1 * 2) AS e0, count() c" + from + " GROUP BY " + key + " ORDER BY e0")
                                    .expectSize()
                                    .returns(arithmeticKeyResults[i]);
                        }
                        assertQuery("SELECT upper(r.sym) e0, l.k, count() c" + from + " GROUP BY e0, 2 ORDER BY e0, l.k")
                                .expectSize()
                                .returns(functionKeyResults[i]);
                    }
                }
            }
        });
    }

    @Test
    public void testGroupByIndexOutsideSelectList() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab as (select x, x%2 as y from long_sequence(2))");
            assertError(
                    "select * from tab group by 5",
                    "[27] GROUP BY position 5 is not in select list"
            );
        });
    }

    @Test
    public void testGroupByInterval1() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, rnd.nextInt(4));

        assertMemoryLeak(() -> assertQuery("select i, count() from (" +
                "  (select interval(100000,200000) i) " +
                "  union all " +
                "  (select interval(100000,200000) i) " +
                "  union all " +
                "  (select null::interval i)" +
                ")")
                .expectSize()
                .noLeakCheck()
                .returns("""
                        i\tcount
                        ('1970-01-01T00:00:00.100Z', '1970-01-01T00:00:00.200Z')\t2
                        \t1
                        """));
    }

    @Test
    public void testGroupByInterval2() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, rnd.nextInt(4));

        assertMemoryLeak(() -> assertQuery("select i, s, count() from (" +
                "  (select interval(100000,200000) i, 'foobar' s) " +
                "  union all " +
                "  (select interval(100000,200000) i, 'foobar' s) " +
                "  union all " +
                "  (select null::interval i, null::string s)" +
                ")")
                .expectSize()
                .noLeakCheck()
                .returns("""
                        i\ts\tcount
                        ('1970-01-01T00:00:00.100Z', '1970-01-01T00:00:00.200Z')\tfoobar\t2
                        \t\t1
                        """));
    }

    @Test
    public void testGroupByInvalidOrderByExpression() throws Exception {
        assertQuery("SELECT ts AS ref0 FROM x WHERE 1=1 GROUP BY ts ORDER BY (ts) NOT IN ('{}') LIMIT 1;")
                .ddl("CREATE TABLE x (ts TIMESTAMP, event SHORT, origin SHORT) TIMESTAMP(ts);")
                .fails(69, "Invalid date");
    }

    @Test
    public void testGroupByKeySpellings() throws Exception {
        // the select list and ORDER BY may spell a key differently from GROUP BY
        assertMemoryLeak(() -> {
            createHavingTable();
            assertQuery("SELECT x != 5 k, count() c FROM t GROUP BY x <> 5 ORDER BY x != 5")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tc
                            false\t1
                            true\t5
                            """);
            assertQuery("SELECT x <> 5 k, count() c FROM t GROUP BY x != 5 ORDER BY k")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tc
                            false\t1
                            true\t5
                            """);
            assertQuery("SELECT x::LONG + 1_000 k FROM t GROUP BY x::long + 1000 ORDER BY k LIMIT -1")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k
                            1007
                            """);
            assertQuery("SELECT (x > 2) = TRUE k, count() c FROM t GROUP BY (x > 2) = true ORDER BY k")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tc
                            false\t3
                            true\t3
                            """);
            assertQuery("SELECT x + 100 k FROM t GROUP BY x + 10")
                    .noLeakCheck()
                    .fails(7, "column must appear in GROUP BY clause or aggregate function");
            assertQuery("SELECT x + 1_0 k FROM t GROUP BY x + 1_00")
                    .noLeakCheck()
                    .fails(7, "column must appear in GROUP BY clause or aggregate function");
            assertQuery("SELECT x = NULL k FROM t GROUP BY x = 5")
                    .noLeakCheck()
                    .fails(7, "column must appear in GROUP BY clause or aggregate function");
            // quoted text is a value, whose case and separators count
            assertQuery("SELECT concat(sym, '1') k FROM t GROUP BY concat(sym, 1)")
                    .noLeakCheck()
                    .fails(14, "column must appear in GROUP BY clause or aggregate function");
            assertQuery("SELECT concat(sym, '_A') k FROM t GROUP BY concat(sym, '_a')")
                    .noLeakCheck()
                    .fails(14, "column must appear in GROUP BY clause or aggregate function");
            assertQuery("SELECT concat(sym, '_a') k FROM t GROUP BY concat(sym, 'a')")
                    .noLeakCheck()
                    .fails(14, "column must appear in GROUP BY clause or aggregate function");
        });
    }

    @Test
    public void testGroupByMixedRealKeyAndConstantBind() throws Exception {
        // Real column key plus constant bind projection: the bind goes to
        // the outer virtual projection while the real column stays in the
        // inner GROUP BY key set. Both keyed and non-empty input flow.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (c STRING)");
            execute("INSERT INTO t VALUES ('A'), ('A'), ('B')");
            bindVariableService.clear();
            bindVariableService.setStr("b0", "X");
            assertQuery("SELECT :b0 AS e0, c, count() AS a0 FROM t GROUP BY c ORDER BY c")
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            e0\tc\ta0
                            X\tA\t2
                            X\tB\t1
                            """);
        });
    }

    @Test
    public void testGroupByNonPartitioned() throws Exception {
        assertQuery("SELECT k, sum(val) FROM tab ORDER BY k LIMIT 3;")
                .ddl("CREATE TABLE tab AS (SELECT rnd_str(4, 4, 0) k, rnd_double() val FROM long_sequence(100000));")
                .expectSize()
                .returns("""
                        k\tsum
                        BBBE\t0.7453598685393461
                        BBBI\t0.7394866029725212
                        BBBK\t1.370328208214273
                        """);
    }

    @Test
    public void testGroupByNullKeyBeforeOtherKeys() throws Exception {
        // A NULL key takes no bytes in the map key, so the keys after it read their own values, in
        // the fixed-size key layout and in the var-size one. The NULL key is a subquery column, or
        // a CASE without a non-NULL branch, which the optimizer keeps as a key, unlike a bare NULL.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x INT, s STRING)");
            execute("INSERT INTO t VALUES (1, 'a'), (1, 'a'), (2, ''), (3, 'ccc')");
            assertQuery("SELECT k, x, count() c FROM (SELECT null AS k, x FROM t) GROUP BY k, x ORDER BY x")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tx\tc
                            null\t1\t2
                            null\t2\t1
                            null\t3\t1
                            """);
            assertQuery("SELECT k, s, x, count() c FROM (SELECT null AS k, s, x FROM t) GROUP BY k, s, x ORDER BY x")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\ts\tx\tc
                            null\ta\t1\t2
                            null\t\t2\t1
                            null\tccc\t3\t1
                            """);
            assertQuery("SELECT CASE WHEN x > 1 THEN NULL END AS k, x + 1 AS b, count() c FROM t GROUP BY 1, 2 ORDER BY 2")
                    .noLeakCheck()
                    .withPlanContaining("keys: [k,b]")
                    .withBatchPlanContaining("columns: [null AS k, b, c]", "keys: [x + 1 AS b]")
                    .expectSize()
                    .returns("""
                            k\tb\tc
                            null\t2\t2
                            null\t3\t1
                            null\t4\t1
                            """);
            assertQuery("SELECT x * 2 AS d, CASE WHEN x > 1 THEN NULL END AS k, concat(s, '!') AS b, count() c FROM t GROUP BY 1, 2, 3 ORDER BY 1")
                    .noLeakCheck()
                    .withPlanContaining("keys: [d,k,b]")
                    .withBatchPlanContaining("columns: [d, null AS k, b, c]", "keys: [x * 2 AS d, concat(s, '!') AS b]")
                    .expectSize()
                    .returns("""
                            d\tk\tb\tc
                            2\tnull\ta!\t2
                            4\tnull\t!\t1
                            6\tnull\tccc!\t1
                            """);
        });
    }

    @Test
    public void testGroupByNullLiteralKey() throws Exception {
        // Regression: a bare `null` literal in the SELECT list referenced from GROUP BY
        // used to blow up the map key sink codegen with
        //     IllegalArgumentException: Unexpected function type: NULL
        // The NULL-typed key is now stored as a zero-width column (no bytes reserved),
        // so all rows collapse into a single group as expected.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (v INT) ");
            execute("INSERT INTO t VALUES (1), (2), (3)");
            assertQuery("SELECT null AS e0, avg(v) AS a0 FROM t GROUP BY 1")
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            e0\ta0
                            null\t2.0
                            """);
            // A real key alongside the constant NULL still grouped per real-key value.
            execute("CREATE TABLE t2 (k INT, v INT)");
            execute("INSERT INTO t2 VALUES (1, 10), (1, 20), (2, 30)");
            assertQuery("SELECT null AS e0, k, avg(v) AS a FROM t2 GROUP BY 1, k ORDER BY k")
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            e0\tk\ta
                            null\t1\t15.0
                            null\t2\t30.0
                            """);
        });
    }

    @Test
    public void testGroupByNullLiteralKeyWithTightMapPage() throws Exception {
        // A 17-byte map page fits the 16-byte value of count_distinct() or avg() but not a key
        // length header in front of it, on the single-threaded and on the parallel factory.
        setProperty(PropertyKey.CAIRO_SQL_SMALL_MAP_PAGE_SIZE, 17);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE null_key_t (v INT)");
            execute("INSERT INTO null_key_t VALUES (1), (1), (2)");
            assertQuery("""
                    SELECT null AS e0, count_distinct(cnt) AS a0
                    FROM (SELECT v AS k, count() AS cnt FROM null_key_t)
                    GROUP BY 1
                    """)
                    .noLeakCheck()
                    .withPlanContaining("GroupBy vectorized: false")
                    .withBatchPlanContaining("Group By", "keys: [null AS e0, cnt AS distinct_arg]", "values: [count(distinct_arg) AS a0]")
                    .expectSize()
                    .returns("""
                            e0\ta0
                            null\t2
                            """);
            assertQuery("SELECT null AS e0, avg(v) AS a0 FROM null_key_t GROUP BY 1")
                    .noLeakCheck()
                    .withPlanContaining("Async Group By")
                    .withBatchPlanContaining("Group By", "keys: [null AS e0]", "values: [avg(v) AS a0]")
                    .expectSize()
                    .returns("""
                            e0\ta0
                            null\t1.3333333333333333
                            """);
        });
    }

    @Test
    public void testGroupByOrderByExpression() throws Exception {
        assertQuery("SELECT ts AS ref0 FROM x WHERE 1=1 GROUP BY ts ORDER BY (ts) NOT IN ('1970-01-01T00:00:00.000002Z');")
                .ddl("CREATE TABLE x AS (SELECT x::timestamp AS ts, x::short AS event, x::short AS origin FROM long_sequence(2)) TIMESTAMP(ts);")
                .returns("""
                        ref0
                        1970-01-01T00:00:00.000002Z
                        1970-01-01T00:00:00.000001Z
                        """);
    }

    @Test
    public void testGroupByOrderByExpressionOverNonSelectedColumn() throws Exception {
        // ORDER BY an expression over a column that the select list does not output, such as
        // price * 2, adds the expression to the GROUP BY model as a hidden key, so the groups split
        // by it. When the select list also needs a projection above the GROUP BY model, as with
        // avg(price) + 1, that projection used to reference the key as a regular column, so the
        // query, and SELECT * over it, returned an extra column named "column".
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO trades VALUES
                        ('2000-01-01T00:00:00.000000Z', 'A', 10.0),
                        ('2000-01-01T00:00:01.000000Z', 'B', 20.0),
                        ('2000-01-01T00:00:02.000000Z', 'A', 30.0),
                        ('2000-01-01T00:00:03.000000Z', 'C', 40.0)
                    """);

            final String splitGroups = """
                    sym\ta
                    A\t11.0
                    B\t21.0
                    A\t31.0
                    C\t41.0
                    """;
            final String[][] queries = {
                    {"SELECT sym, avg(price) + 1 a FROM trades ORDER BY price * 2, sym", splitGroups},
                    {"SELECT sym, avg(price) + 1 a FROM trades ORDER BY abs(price), sym", splitGroups},
                    {"SELECT sym, avg(price) + 1 a FROM trades ORDER BY price::INT, sym", splitGroups},
                    {"SELECT sym, avg(price) + 1 a FROM trades WHERE price > 0 ORDER BY price * 2, sym", splitGroups},
                    // a duplicate aggregate puts a projection above the GROUP BY model
                    {
                            "SELECT sym, avg(price) a, avg(price) b FROM trades ORDER BY price * 2, sym",
                            """
                            sym\ta\tb
                            A\t10.0\t10.0
                            B\t20.0\t20.0
                            A\t30.0\t30.0
                            C\t40.0\t40.0
                            """
                    },
                    // so does a constant
                    {
                            "SELECT sym, 1 one, avg(price) a FROM trades ORDER BY price * 2, sym",
                            """
                            sym\tone\ta
                            A\t1\t10.0
                            B\t1\t20.0
                            A\t1\t30.0
                            C\t1\t40.0
                            """
                    },
                    // with DISTINCT, the distinct model referenced the expression as a regular column
                    {
                            "SELECT DISTINCT sym, count() c FROM trades ORDER BY max(price) * 2, sym",
                            """
                            sym\tc
                            B\t1
                            A\t2
                            C\t1
                            """
                    },
                    {
                            "SELECT DISTINCT sym, avg(price) a FROM trades GROUP BY sym ORDER BY sym || 'x'",
                            """
                            sym\ta
                            A\t20.0
                            B\t20.0
                            C\t40.0
                            """
                    },
            };
            // SAMPLE BY with FILL, and ALIGN TO FIRST OBSERVATION, which keeps the SAMPLE BY model,
            // with and without a projection above it; their sorted cursors do not report a size
            final String[][] sampleByQueries = {
                    {
                            "SELECT ts, avg(price) + 1 a FROM trades SAMPLE BY 1s ORDER BY price * 2",
                            """
                            ts\ta
                            2000-01-01T00:00:00.000000Z\t11.0
                            2000-01-01T00:00:01.000000Z\t21.0
                            2000-01-01T00:00:02.000000Z\t31.0
                            2000-01-01T00:00:03.000000Z\t41.0
                            """
                    },
                    {
                            "SELECT ts, avg(price) + 1 a FROM trades WHERE sym = 'A' SAMPLE BY 1s FILL(NULL) ORDER BY price * 2, ts",
                            """
                            ts\ta
                            2000-01-01T00:00:00.000000Z\t11.0
                            2000-01-01T00:00:01.000000Z\tnull
                            2000-01-01T00:00:02.000000Z\tnull
                            2000-01-01T00:00:00.000000Z\tnull
                            2000-01-01T00:00:01.000000Z\tnull
                            2000-01-01T00:00:02.000000Z\t31.0
                            """
                    },
                    {
                            "SELECT ts, avg(price) a FROM trades SAMPLE BY 1s ALIGN TO FIRST OBSERVATION ORDER BY price * 2, ts",
                            """
                            ts\ta
                            2000-01-01T00:00:00.000000Z\t10.0
                            2000-01-01T00:00:01.000000Z\t20.0
                            2000-01-01T00:00:02.000000Z\t30.0
                            2000-01-01T00:00:03.000000Z\t40.0
                            """
                    },
                    {
                            "SELECT ts, avg(price) + 1 a FROM trades SAMPLE BY 1s ALIGN TO FIRST OBSERVATION ORDER BY price * 2, ts",
                            """
                            ts\ta
                            2000-01-01T00:00:00.000000Z\t11.0
                            2000-01-01T00:00:01.000000Z\t21.0
                            2000-01-01T00:00:02.000000Z\t31.0
                            2000-01-01T00:00:03.000000Z\t41.0
                            """
                    },
            };
            for (String[] query : queries) {
                assertOrderByHiddenKeyNoLeakCheck(query[0], query[1], true);
            }
            for (String[] query : sampleByQueries) {
                assertOrderByHiddenKeyNoLeakCheck(query[0], query[1], false);
            }

            // a re-sort over the query drops its ORDER BY, and the groups still split by the hidden key
            assertQuery("SELECT * FROM (" + queries[0][0] + ") ORDER BY sym, a")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sym\ta
                            A\t11.0
                            A\t31.0
                            B\t21.0
                            C\t41.0
                            """);

            // the sort still reads the hidden key
            assertQuery(queries[0][0])
                    .noLeakCheck()
                    .withBatchPlan("""
                            ----------------------------------------------
                            | Id | Operation          | Table  | Workers |
                            ----------------------------------------------
                            |  0 | Projection         |        |       1 |
                            |  1 | └─Sort             |        |       1 |
                            |  2 |   └─Projection     |        |       1 |
                            |  3 |     └─Group By     |        |       1 |
                            |  4 |       └─Table Scan | trades |       1 |
                            ----------------------------------------------
                            
                              0 - columns: [sym, a]
                              1 - keys: [column1, sym]
                              2 - columns: [sym, avg + 1 AS a, column AS column1]
                              3 - keys: [sym, price * 2 AS column]
                                  values: [avg(price)]
                            """)
                    .assertsPlan("""
                            SelectedRecord
                                Encode sort light
                                  keys: [column1, sym]
                                    VirtualRecord
                                      functions: [sym,avg+1,column]
                                        Async Group By workers: 1
                                          keys: [sym,column]
                                          keyFunctions: [price*2]
                                          values: [avg(price)]
                                          filter: null
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: trades
                            """);
        });
    }

    @Test
    public void testGroupByRepeatedKeyOrderByTimestampLimitKeepsTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, k INT, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE m (ts TIMESTAMP, i INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                        ('2024-01-01T00:00:00Z', 1, 1.0),
                        ('2024-01-01T00:30:00Z', 2, 2.0),
                        ('2024-01-01T01:00:00Z', 1, 3.0),
                        ('2024-01-01T02:00:00Z', 2, 4.0),
                        ('2024-01-01T03:00:00Z', 1, 5.0)
                    """);
            execute("""
                    INSERT INTO m VALUES
                        ('2024-01-01T00:45:00Z', 1),
                        ('2024-01-01T01:00:00Z', 2),
                        ('2024-01-01T02:30:00Z', 3)
                    """);
            final String grouped = "SELECT ts, k, k + 1 k1, sum(v) s FROM t GROUP BY ts, k, k + 1 ORDER BY ts LIMIT 4";
            final String groupedRows = """
                    ts\tk\tk1\ts
                    2024-01-01T00:00:00.000000Z\t1\t2\t1.0
                    2024-01-01T00:30:00.000000Z\t2\t3\t2.0
                    2024-01-01T01:00:00.000000Z\t1\t2\t3.0
                    2024-01-01T02:00:00.000000Z\t2\t3\t4.0
                    """;
            assertQuery(grouped)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns(groupedRows);
            assertQuery("SELECT ts, sum(s) s FROM (" + grouped + ") SAMPLE BY 1h")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\ts
                            2024-01-01T00:00:00.000000Z\t3.0
                            2024-01-01T01:00:00.000000Z\t3.0
                            2024-01-01T02:00:00.000000Z\t4.0
                            """);
            assertQuery("SELECT m.ts, m.i, g.s FROM m ASOF JOIN (" + grouped + ") g")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            ts\ti\ts
                            2024-01-01T00:45:00.000000Z\t1\t2.0
                            2024-01-01T01:00:00.000000Z\t2\t3.0
                            2024-01-01T02:30:00.000000Z\t3\t4.0
                            """);
            assertQuery("SELECT m.ts, m.i, g.s FROM m LT JOIN (" + grouped + ") g")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            ts\ti\ts
                            2024-01-01T00:45:00.000000Z\t1\t2.0
                            2024-01-01T01:00:00.000000Z\t2\t2.0
                            2024-01-01T02:30:00.000000Z\t3\t4.0
                            """);
            execute("CREATE TABLE c AS (" + grouped + ")");
            assertQuery("SELECT * FROM c")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns(groupedRows);
        });
    }

    @Test
    public void testGroupBySingleVarcharKeyFromSampleByWithFill() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, rnd.nextInt(4));

        assertMemoryLeak(() -> {
            execute("create table t (vch varchar, l long, ts timestamp) timestamp(ts) partition by day;");
            execute("""
                    insert into t values\s
                    ('USD', 1, '2021-11-17T17:00:00.000000Z'),
                    ('USD', 2, '2021-11-17T17:35:02.000000Z'),
                    ('EUR', 3, '2021-11-17T17:45:02.000000Z'),
                    ('USD', 1, '2021-11-17T19:04:00.000000Z'),
                    ('USD', 2, '2021-11-17T19:35:02.000000Z'),
                    ('USD', 3, '2021-11-17T19:45:02.000000Z');""");

            String query = """
                    with samp as (
                      select ts, vch, min(l), max(l)
                      from t
                      sample by 1h fill(prev)
                    )
                    select vch, sum(min)
                    from samp
                    order by vch;""";

            assertQuery(query)
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            vch\tsum
                            EUR\t9
                            USD\t3
                            """);
        });
    }

    @Test
    public void testGroupBySingleVarcharKeyFromUnionAllAndFunction() throws Exception {
        // grouping by a single varchar key uses a fast-path which assume most of the time keys are just stable
        // pointers into mmaped memory. This test verifies that the fast-path is not broken when some grouping
        // keys are indeed stable and some are not. to_uppercase() produces a varchar which is not stable.

        assertMemoryLeak(() -> {
            execute("create table tab1 as (select (x % 5)::varchar as vch, x, now() as ts from long_sequence(20)) \n" +
                    "timestamp(ts) PARTITION by day");

            String query = """
                    with\s
                      w1 as (
                        select * from tab1
                        order by vch asc
                      ),\s
                      w2 as (
                        select * from tab1
                        order by vch desc
                      ),
                      u as (select * from w1
                        UNION all w2
                      ),
                      uo as (
                        select * from u order by vch
                      ),
                      grouped as (
                        select vch, count(vch)
                        from uo
                        order by vch
                      ),
                      nested as (
                        select vch, sum(count) from grouped
                        group by vch
                        order by vch
                      )
                    select tab1.vch, tab1.x, nested.vch as nested_vch, sum
                    from tab1
                    join nested on nested.vch = tab1.vch;""";
            assertQuery(query)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            vch\tx\tnested_vch\tsum
                            1\t1\t1\t8
                            2\t2\t2\t8
                            3\t3\t3\t8
                            4\t4\t4\t8
                            0\t5\t0\t8
                            1\t6\t1\t8
                            2\t7\t2\t8
                            3\t8\t3\t8
                            4\t9\t4\t8
                            0\t10\t0\t8
                            1\t11\t1\t8
                            2\t12\t2\t8
                            3\t13\t3\t8
                            4\t14\t4\t8
                            0\t15\t0\t8
                            1\t16\t1\t8
                            2\t17\t2\t8
                            3\t18\t3\t8
                            4\t19\t4\t8
                            0\t20\t0\t8
                            """);
        });
    }

    @Test
    public void testGroupBySingleVarcharKeyFromVarcharAggregate() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_UNORDERED_MAP_MAX_ENTRY_SIZE, 32);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (sym SYMBOL, v VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                        ('a', 'apple', '2024-01-01T00:00:01.000000Z'),
                        ('a', 'żółć-żółć', '2024-01-01T00:00:02.000000Z'),
                        ('b', 'apple', '2024-01-01T00:00:03.000000Z'),
                        ('b', 'cherry', '2024-01-01T00:00:04.000000Z'),
                        ('c', 'żółć-żółć', '2024-01-01T00:00:05.000000Z'),
                        ('c', 'apple', '2024-01-01T00:00:06.000000Z'),
                        ('d', NULL, '2024-01-01T00:00:07.000000Z')
                    """);
            final String query = "SELECT k, count() c FROM (SELECT sym, %s(v) k FROM t GROUP BY sym) GROUP BY k ORDER BY k";
            assertQuery(String.format(query, "first")).noLeakCheck().expectSize().returns("""
                    k\tc
                    \t1
                    apple\t2
                    żółć-żółć\t1
                    """);
            assertQuery(String.format(query, "last")).noLeakCheck().expectSize().returns("""
                    k\tc
                    \t1
                    apple\t1
                    cherry\t1
                    żółć-żółć\t1
                    """);
            assertQuery(String.format(query, "min")).noLeakCheck().expectSize().returns("""
                    k\tc
                    \t1
                    apple\t3
                    """);
            assertQuery(String.format(query, "max")).noLeakCheck().expectSize().returns("""
                    k\tc
                    \t1
                    cherry\t1
                    żółć-żółć\t2
                    """);
        });
    }

    @Test
    public void testGroupByTimestampKeyOrderedDescKeepsFirstAndLast() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, i INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO t VALUES
                        ('2024-01-01T00:00:00', 1), ('2024-01-01T00:00:00', 2),
                        ('2024-01-01T01:00:00', 3), ('2024-01-01T01:00:00', 4)""");
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelGroupByEnabled(isParallel);
                // a stream GROUP BY feeds the rows, so neither its backward scan nor the copying sort knows their count;
                // the parallel one emits them in the order itself, without the sort that gives the serial one row ids
                assertQuery("SELECT ts k, first(i), last(i) FROM t ORDER BY k DESC")
                        .noLeakCheck()
                        .timestampDesc("k")
                        .supportsRandomAccess(!isParallel)
                        .returns("""
                                k\tfirst\tlast
                                2024-01-01T01:00:00.000000Z\t3\t4
                                2024-01-01T00:00:00.000000Z\t1\t2
                                """);
            }
        });
    }

    @Test
    public void testGroupByTrivialExpressionKeyBesideUnaryKey() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES (1, 0), (2, 1000), (1, 2000)");
            assertQuery("SELECT a, a + 1, -a, count() FROM t GROUP BY a, a + 1, -a ORDER BY a")
                    .expectSize()
                    .noLeakCheck()
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Sort             |       |       1 |
                            |  1 | └─Projection     |       |       1 |
                            |  2 |   └─Group By     |       |       1 |
                            |  3 |     └─Table Scan | t     |       1 |
                            -------------------------------------------
                            
                              0 - keys: [a]
                              1 - columns: [a, a + 1 AS column, column1, count]
                              2 - keys: [a, -a AS column1]
                                  values: [count()]
                            """)
                    .withPlan("""
                            Encode sort light
                              keys: [a]
                                VirtualRecord
                                  functions: [a,a+1,column1,count]
                                    Async Group By workers: 1
                                      keys: [a,column1]
                                      keyFunctions: [-a]
                                      values: [count(*)]
                                      filter: null
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t
                            """)
                    .returns("""
                            a\tcolumn\tcolumn1\tcount
                            1\t2\t-1\t2
                            2\t3\t-2\t1
                            """);
        });
    }

    @Test
    public void testGroupByTrivialExpressionKeyLiftedUnderOrderBy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES (2, 0), (1, 1000), (2, 2000)");
            assertQuery("SELECT a, a + 1, count()::LONG c FROM t ORDER BY a")
                    .expectSize()
                    .noLeakCheck()
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Sort             |       |       1 |
                            |  1 | └─Projection     |       |       1 |
                            |  2 |   └─Group By     |       |       1 |
                            |  3 |     └─Table Scan | t     |       1 |
                            -------------------------------------------
                            
                              0 - keys: [a]
                              1 - columns: [a, a + 1 AS column, count AS c]
                              2 - keys: [a]
                                  values: [count()]
                            """)
                    .withPlan("""
                            Encode sort light
                              keys: [a]
                                VirtualRecord
                                  functions: [a,a+1,count]
                                    GroupBy vectorized: true workers: 1
                                      keys: [a]
                                      values: [count(*)]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t
                            """)
                    .returns("""
                            a\tcolumn\tc
                            1\t2\t1
                            2\t3\t2
                            """);
        });
    }

    @Test
    public void testGroupByTrivialExpressionKeyReferencedByAlias() throws Exception {
        // AggregateRewrite drops a trivial key such as 859371 + (cnt * -237288)
        // when its base column (cnt) is also a key, and computes it above the
        // aggregate. A GROUP BY that names the dropped key by its alias must still bind.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE fuzz_t1 (c4 INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO fuzz_t1 VALUES (1, 0), (2, 1000), (1, 2000)");
            String expected = """
                    e0\te1\ta0
                    1\t622083\t1
                    2\t384795\t1
                    """;
            String body = "FROM (SELECT c4 AS k, count() AS cnt FROM fuzz_t1) t0\n";
            // alias reference in GROUP BY - the shape the query fuzzer hit
            assertQuery("SELECT t0.cnt AS e0, (859371 + (t0.cnt * -237288)) AS e1, count() AS a0\n"
                    + body + "GROUP BY t0.cnt, e1 ORDER BY 1 ASC, e1")
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);
            // and the same query spelling out the expression in GROUP BY
            assertQuery("SELECT t0.cnt AS e0, (859371 + (t0.cnt * -237288)) AS e1, count() AS a0\n"
                    + body + "GROUP BY t0.cnt, (859371 + (t0.cnt * -237288)) ORDER BY 1 ASC, e1")
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);
        });
    }

    @Test
    public void testGroupByVarchar() throws Exception {
        assertQuery("select key, max(value) from t group by key order by key")
                .ddl("create table t as ( select (x%10)::varchar key, x as value from long_sequence(100)); ")
                .expectSize()
                .returns("""
                        key\tmax
                        0\t100
                        1\t91
                        2\t92
                        3\t93
                        4\t94
                        5\t95
                        6\t96
                        7\t97
                        8\t98
                        9\t99
                        """);
    }

    @Test
    public void testGroupByVectorizedStartsAtConfiguredCapacity() throws Exception {
        // A vectorized GROUP BY allocates no hash table until its cursor opens, then starts with
        // one hash table per worker, each of the configured capacity.
        assertMemoryLeak(() -> {
            createCursorSubQueryTables();
            setProperty(PropertyKey.CAIRO_SQL_GROUPBY_MAP_CAPACITY, 4096);
            final long pRosti = Rosti.alloc(new ArrayColumnTypes().add(ColumnType.INT).add(ColumnType.INT), 4096);
            final long tableSize = Rosti.getAllocMemory(pRosti);
            Rosti.free(pRosti);
            final SqlExecutionContext context = TestUtils.createSqlExecutionCtx(engine, 4);
            context.setParallelGroupByEnabled(true);
            final long before = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_ROSTI);
            try (RecordCursorFactory factory = select("SELECT v, max(c1) m FROM tb2 GROUP BY v ORDER BY v", context)) {
                Assert.assertEquals(before, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_ROSTI));
                final StringSink sink = new StringSink();
                try (RecordCursor cursor = factory.getCursor(context)) {
                    // NATIVE_ROSTI per-worker table allocation is specific to LEGACY vectorized Rosti GROUP BY.
                    if (context.getQueryEngine() != QueryEngine.BATCH) {
                        Assert.assertEquals(4 * tableSize, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_ROSTI) - before);
                    }
                    println(factory.getMetadata(), cursor, sink);
                }
                TestUtils.assertEquals("""
                        v\tm
                        0\t20
                        5\t10
                        100\t30
                        """, sink);
            }
        });
    }

    @Test
    public void testGroupByWithAliasClash1() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, rnd.nextInt(4));

        assertMemoryLeak(() -> {
            execute(
                    "create table t as (" +
                            "    select 1 as l, 'a' as s, -1 max " +
                            "    union all " +
                            "    select 1, 'a', -2" +
                            "    )"
            );

            String query = "select s, max, max(l) from t group by s, max order by s, max";
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Sort           |       |       1 |
                            |  1 | └─Group By     |       |       1 |
                            |  2 |   └─Table Scan | t     |       1 |
                            -----------------------------------------
                            
                              0 - keys: [s, max]
                              1 - keys: [s, max]
                                  values: [max(l) AS max1]
                            """)
                    .assertsPlan("""
                            Encode sort light
                              keys: [s, max]
                                Async Group By workers: 1
                                  keys: [s,max]
                                  values: [max(l)]
                                  filter: null
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t
                            """);

            assertQuery(query)
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            s\tmax\tmax1
                            a\t-2\t1
                            a\t-1\t1
                            """);
        });
    }

    @Test
    public void testGroupByWithAliasClash2() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, rnd.nextInt(4));

        assertMemoryLeak(() -> {
            execute("create table t1 as (select x, x%2 as y from long_sequence(2))");
            execute("create table t2 as (select x, x%2 as y from long_sequence(2))");

            String query = "select t1.x, max(t2.y), t2.x " +
                    "from t1 " +
                    "join t2 on t1.y = t2.y  " +
                    "group by t1.x, t2.x " +
                    "order by t1.x, t2.x";

            assertQuery(query)
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            x\tmax\tx1
                            1\t1\t1
                            2\t0\t2
                            """);
        });
    }

    @Test
    public void testGroupByWithAliasClash3() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, rnd.nextInt(4));

        assertMemoryLeak(() -> {
            execute("create table t1 as (select x, x%2 as y from long_sequence(2))");
            execute("create table t2 as (select x, x%2 as y from long_sequence(2))");

            String query = "select t1.x, max(t2.y), case when t1.x > 1 then 100*t1.x else 10*t2.x end " +
                    "from t1 " +
                    "join t2 on t1.y = t2.y  " +
                    "group by t1.x, t2.x " +
                    "order by t1.x, t2.x";

            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -------------------------------------------------
                            | Id | Operation              | Table | Workers |
                            -------------------------------------------------
                            |  0 | Projection             |       |       1 |
                            |  1 | └─Sort                 |       |       1 |
                            |  2 |   └─Projection         |       |       1 |
                            |  3 |     └─Group By         |       |       1 |
                            |* 4 |       └─Hash Join      |       |       1 |
                            |  5 |         ├─Table Scan   | t1    |       1 |
                            |  6 |         └─Hash Build   |       |       1 |
                            |  7 |           └─Table Scan | t2    |       1 |
                            -------------------------------------------------
                            
                              0 - columns: [x, max, case]
                              1 - keys: [x, x1]
                              2 - columns: [x, max, case(x > 1, 100 * x, 10 * x1), x1]
                              3 - keys: [t1.x, t2.x AS x1]
                                  values: [max(t2.y)]
                              4 - condition: t1.y = t2.y
                            """)
                    .assertsPlan("""
                            SelectedRecord
                                Encode sort light
                                  keys: [x, x1]
                                    VirtualRecord
                                      functions: [x,max,case([1<x,100*x,10*x1]),x1]
                                        Async Hash Join Group By workers: 1
                                          logicalJoinType: inner
                                          physicalJoinType: inner
                                          inputSwapped: false
                                          condition: t1.y=t2.y
                                          buildStrategy: shared
                                          buildPayload: copied when the probe is large enough
                                          keys: [x,x1]
                                          values: [max(t2.y)]
                                            Probe
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: t1
                                            Build
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: t2
                            """);

            assertQuery(query)
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            x\tmax\tcase
                            1\t1\t10
                            2\t0\t200
                            """);
        });
    }

    @Test
    public void testGroupByWithAliasClash4() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, rnd.nextInt(4));

        assertMemoryLeak(() -> {
            execute("create table t1 as (select x, x%2 as y from long_sequence(2))");
            execute("create table t2 as (select x, x%2 as y from long_sequence(2))");

            String query = "select t1.x, max(t2.y), case when t1.x > 1 then 30*t1.x else 20*t2.x end " +
                    "from t1 " +
                    "join t2 on t1.y = t2.y  " +
                    "group by t1.x, t2.x, case when t1.x > 1 then 30*t1.x else 20*t2.x end";

            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Projection         |       |       1 |
                            |  1 | └─Group By         |       |       1 |
                            |* 2 |   └─Hash Join      |       |       1 |
                            |  3 |     ├─Table Scan   | t1    |       1 |
                            |  4 |     └─Hash Build   |       |       1 |
                            |  5 |       └─Table Scan | t2    |       1 |
                            ---------------------------------------------
                            
                              0 - columns: [x, max, case]
                              1 - keys: [t1.x, t2.x AS x1, case(t1.x > 1, 30 * t1.x, 20 * t2.x)]
                                  values: [max(t2.y)]
                              2 - condition: t1.y = t2.y
                            """)
                    .assertsPlan("""
                            SelectedRecord
                                Async Hash Join Group By workers: 1
                                  logicalJoinType: inner
                                  physicalJoinType: inner
                                  inputSwapped: false
                                  condition: t1.y=t2.y
                                  buildStrategy: shared
                                  buildPayload: copied when the probe is large enough
                                  keys: [x,x1,case]
                                  keyFunctions: [case([1<t1.x,30*t1.x,20*t2.x])]
                                  values: [max(t2.y)]
                                    Probe
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t1
                                    Build
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t2
                            """);

            assertQuery(query)
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            x\tmax\tcase
                            1\t1\t20
                            2\t0\t60
                            """);
        });
    }

    @Test
    public void testGroupByWithAliasClash5() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, rnd.nextInt(4));

        assertMemoryLeak(() -> {
            execute("create table t1 as (select x::int as x, x%2 as y from long_sequence(2))");
            execute("create table t2 as (select x::int as x, x%2 as y from long_sequence(2))");

            String query = "select t1.x, max(t2.y), dateadd('d', t1.x, '2023-03-01T00:00:00')::long + t2.x " +
                    "from t1 " +
                    "join t2 on t1.y = t2.y  " +
                    "group by t1.x, t2.x, dateadd('d', t1.x, '2023-03-01T00:00:00') " +
                    "order by 1";

            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------------
                            | Id | Operation            | Table | Workers |
                            -----------------------------------------------
                            |  0 | Sort                 |       |       1 |
                            |  1 | └─Projection         |       |       1 |
                            |  2 |   └─Group By         |       |       1 |
                            |* 3 |     └─Hash Join      |       |       1 |
                            |  4 |       ├─Table Scan   | t1    |       1 |
                            |  5 |       └─Hash Build   |       |       1 |
                            |  6 |         └─Table Scan | t2    |       1 |
                            -----------------------------------------------
                            
                              0 - keys: [x]
                              1 - columns: [x, max, dateadd::LONG + x1 AS column]
                              2 - keys: [t1.x, t2.x AS x1, dateadd('d', t1.x, '2023-03-01T00:00:00'::TIMESTAMP)]
                                  values: [max(t2.y)]
                              3 - condition: t1.y = t2.y
                            """)
                    .assertsPlan("""
                            Encode sort light
                              keys: [x]
                                VirtualRecord
                                  functions: [x,max,dateadd::long+x1]
                                    Async Hash Join Group By workers: 1
                                      logicalJoinType: inner
                                      physicalJoinType: inner
                                      inputSwapped: false
                                      condition: t1.y=t2.y
                                      buildStrategy: shared
                                      buildPayload: copied when the probe is large enough
                                      keys: [x,x1,dateadd]
                                      keyFunctions: [dateadd('d',t1.x,2023-03-01T00:00:00.000000Z)]
                                      values: [max(t2.y)]
                                        Probe
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t1
                                        Build
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t2
                            """);

            assertQuery(query)
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            x\tmax\tcolumn
                            1\t1\t1677715200000001
                            2\t0\t1677801600000002
                            """);
        });
    }

    @Test
    public void testGroupByWithAliasClash6() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, rnd.nextInt(4));

        assertMemoryLeak(() -> {
            execute("create table t1 as (select x::int as x, x%2 as y from long_sequence(2))");
            execute("create table t2 as (select x::int as x, x%2 as y from long_sequence(2))");

            String query = "select t1.x, max(t2.y), dateadd('s', max(t2.y)::int, dateadd('d', t1.x, '2023-03-01T00:00:00') ) " +
                    "from t1 " +
                    "join t2 on t1.y = t2.y  " +
                    "group by t1.x, t2.x, dateadd('d', t1.x, '2023-03-01T00:00:00') " +
                    "order by 1, 2, 3";

            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------------
                            | Id | Operation            | Table | Workers |
                            -----------------------------------------------
                            |  0 | Sort                 |       |       1 |
                            |  1 | └─Projection         |       |       1 |
                            |  2 |   └─Group By         |       |       1 |
                            |* 3 |     └─Hash Join      |       |       1 |
                            |  4 |       ├─Table Scan   | t1    |       1 |
                            |  5 |       └─Hash Build   |       |       1 |
                            |  6 |         └─Table Scan | t2    |       1 |
                            -----------------------------------------------
                            
                              0 - keys: [x, max, dateadd]
                              1 - columns: [x, max, dateadd('s', max::INT, dateadd)]
                              2 - keys: [t1.x, t2.x AS x1, dateadd('d', t1.x, '2023-03-01T00:00:00'::TIMESTAMP)]
                                  values: [max(t2.y)]
                              3 - condition: t1.y = t2.y
                            """)
                    .assertsPlan("""
                            Encode sort light
                              keys: [x, max, dateadd]
                                VirtualRecord
                                  functions: [x,max,dateadd('s',max::int,dateadd)]
                                    Async Hash Join Group By workers: 1
                                      logicalJoinType: inner
                                      physicalJoinType: inner
                                      inputSwapped: false
                                      condition: t1.y=t2.y
                                      buildStrategy: shared
                                      buildPayload: copied when the probe is large enough
                                      keys: [x,x1,dateadd]
                                      keyFunctions: [dateadd('d',t1.x,2023-03-01T00:00:00.000000Z)]
                                      values: [max(t2.y)]
                                        Probe
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t1
                                        Build
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t2
                            """);

            assertQuery(query)
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            x\tmax\tdateadd
                            1\t1\t2023-03-02T00:00:01.000000Z
                            2\t0\t2023-03-03T00:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testGroupByWithDuplicateSelectColumn() throws Exception {
        assertQuery("select key1 as k1, key2, key2, count(*) from t group by key2, k1 order by 1, 2")
                .ddl("create table t as ( select x%2 key1, x%4 key2, x as value from long_sequence(10));")
                .expectSize()
                .returns("""
                        k1\tkey2\tkey21\tcount
                        0\t0\t0\t2
                        0\t2\t2\t3
                        1\t1\t1\t3
                        1\t3\t3\t2
                        """);
    }

    @Test
    public void testGroupByWithLeftJoin() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, rnd.nextInt(4));

        assertMemoryLeak(() -> {
            execute(
                    "create table dim_apTemperature as (" +
                            "  select x::int id," +
                            "         rnd_str('a','b','c') as category," +
                            "         rnd_float() aparent_temperature" +
                            "  from long_sequence(10)" +
                            ");"
            );
            execute(
                    "create table fact_table as (" +
                            "  select x::int id_aparent_temperature," +
                            "         (x * 120000000)::timestamp date_time," +
                            "         rnd_float() radiation," +
                            "         rnd_float() energy_power" +
                            "  from long_sequence(10)" +
                            ");"
            );

            final String expectedResult = """
                    dim_ap_temperature__category\tfact_table__date_time_day\tfact_table__avg_radiation\tfact_table__energy_power
                    c\t1970-01-01T00:00:00.000000Z\t0.5421442091464996\t0.6145070195198059
                    b\t1970-01-01T00:00:00.000000Z\t0.525111973285675\t0.6171746551990509
                    a\t1970-01-01T00:00:00.000000Z\t0.33940355479717255\t0.47865718603134155
                    """;

            String[] joinTypes = new String[]{"Left", "Right", "Full"};
            // With GROUP BY clause
            // This query is generated by Cube.js
            for (String joinType : joinTypes) {
                final String batchJoinNoProj = switch (joinType) {
                    case "Left" -> """
                            -------------------------------------------------------
                            | Id | Operation        | Table             | Workers |
                            -------------------------------------------------------
                            |  0 | Top K            |                   |       1 |
                            |* 1 | └─Hash Left Join |                   |       1 |
                            |  2 |   ├─Table Scan   | fact_table        |       1 |
                            |  3 |   └─Hash Build   |                   |       1 |
                            |  4 |     └─Table Scan | dim_apTemperature |       1 |
                            -------------------------------------------------------
                            
                              0 - keys: [fact_table__avg_radiation desc]
                                  limit: 10000
                                  keys: [dim_ap_temperature.category AS dim_ap_temperature__category, timestamp_floor('d', to_timezone(fact_table.date_time, 'UTC')) AS fact_table__date_time_day]
                              1 - condition: fact_table.id_aparent_temperature = dim_ap_temperature.id
                            
                            Note
                              - operation 0 fuses partition merge into top-N
                            """;
                    case "Right" -> """
                            --------------------------------------------------------
                            | Id | Operation         | Table             | Workers |
                            --------------------------------------------------------
                            |  0 | Top K             |                   |       1 |
                            |* 1 | └─Hash Right Join |                   |       1 |
                            |  2 |   ├─Table Scan    | fact_table        |       1 |
                            |  3 |   └─Hash Build    |                   |       1 |
                            |  4 |     └─Table Scan  | dim_apTemperature |       1 |
                            --------------------------------------------------------
                            
                              0 - keys: [fact_table__avg_radiation desc]
                                  limit: 10000
                                  keys: [dim_ap_temperature.category AS dim_ap_temperature__category, timestamp_floor('d', to_timezone(fact_table.date_time, 'UTC')) AS fact_table__date_time_day]
                              1 - condition: fact_table.id_aparent_temperature = dim_ap_temperature.id
                            
                            Note
                              - operation 0 fuses partition merge into top-N
                            """;
                    default -> """
                            -------------------------------------------------------
                            | Id | Operation        | Table             | Workers |
                            -------------------------------------------------------
                            |  0 | Top K            |                   |       1 |
                            |* 1 | └─Hash Full Join |                   |       1 |
                            |  2 |   ├─Table Scan   | fact_table        |       1 |
                            |  3 |   └─Table Scan   | dim_apTemperature |       1 |
                            -------------------------------------------------------
                            
                              0 - keys: [fact_table__avg_radiation desc]
                                  limit: 10000
                                  keys: [dim_ap_temperature.category AS dim_ap_temperature__category, timestamp_floor('d', to_timezone(fact_table.date_time, 'UTC')) AS fact_table__date_time_day]
                              1 - condition: fact_table.id_aparent_temperature = dim_ap_temperature.id
                            
                            Note
                              - operation 0 fuses partition merge into top-N
                              - operation 1 builds the input that reports fewer rows when it executes and probes the other
                            """;
                };
                final String batchJoinWithProj = switch (joinType) {
                    case "Left" -> """
                            -------------------------------------------------------
                            | Id | Operation        | Table             | Workers |
                            -------------------------------------------------------
                            |  0 | Top K            |                   |       1 |
                            |* 1 | └─Hash Left Join |                   |       1 |
                            |  2 |   ├─Table Scan   | fact_table        |       1 |
                            |  3 |   └─Hash Build   |                   |       1 |
                            |  4 |     └─Table Scan | dim_apTemperature |       1 |
                            -------------------------------------------------------
                            
                              0 - keys: [fact_table__avg_radiation desc]
                                  limit: 10000
                                  keys: [dim_ap_temperature.category, timestamp_floor('d', to_timezone(fact_table.date_time, 'UTC'))]
                              1 - condition: fact_table.id_aparent_temperature = dim_ap_temperature.id
                            
                            Note
                              - operation 0 fuses partition merge into top-N
                            """;
                    case "Right" -> """
                            --------------------------------------------------------
                            | Id | Operation         | Table             | Workers |
                            --------------------------------------------------------
                            |  0 | Top K             |                   |       1 |
                            |* 1 | └─Hash Right Join |                   |       1 |
                            |  2 |   ├─Table Scan    | fact_table        |       1 |
                            |  3 |   └─Hash Build    |                   |       1 |
                            |  4 |     └─Table Scan  | dim_apTemperature |       1 |
                            --------------------------------------------------------
                            
                              0 - keys: [fact_table__avg_radiation desc]
                                  limit: 10000
                                  keys: [dim_ap_temperature.category, timestamp_floor('d', to_timezone(fact_table.date_time, 'UTC'))]
                              1 - condition: fact_table.id_aparent_temperature = dim_ap_temperature.id
                            
                            Note
                              - operation 0 fuses partition merge into top-N
                            """;
                    default -> """
                            -------------------------------------------------------
                            | Id | Operation        | Table             | Workers |
                            -------------------------------------------------------
                            |  0 | Top K            |                   |       1 |
                            |* 1 | └─Hash Full Join |                   |       1 |
                            |  2 |   ├─Table Scan   | fact_table        |       1 |
                            |  3 |   └─Table Scan   | dim_apTemperature |       1 |
                            -------------------------------------------------------
                            
                              0 - keys: [fact_table__avg_radiation desc]
                                  limit: 10000
                                  keys: [dim_ap_temperature.category, timestamp_floor('d', to_timezone(fact_table.date_time, 'UTC'))]
                              1 - condition: fact_table.id_aparent_temperature = dim_ap_temperature.id
                            
                            Note
                              - operation 0 fuses partition merge into top-N
                              - operation 1 builds the input that reports fewer rows when it executes and probes the other
                            """;
                };
                final String query1 = "SELECT\n" +
                        "  \"dim_ap_temperature\".category \"dim_ap_temperature__category\",\n" +
                        "  timestamp_floor('d', to_timezone(\"fact_table\".date_time, 'UTC')) \"fact_table__date_time_day\",\n" +
                        "  avg(\"fact_table\".radiation) \"fact_table__avg_radiation\",\n" +
                        "  avg(\"fact_table\".energy_power) \"fact_table__energy_power\"\n" +
                        "FROM\n" +
                        "  fact_table AS \"fact_table\"\n" +
                        "  " + joinType + " JOIN dim_apTemperature AS \"dim_ap_temperature\" ON \"fact_table\".id_aparent_temperature = \"dim_ap_temperature\".id\n" +
                        "GROUP BY\n" +
                        "  \"dim_ap_temperature__category\",\n" +
                        "  \"fact_table__date_time_day\"\n" +
                        "ORDER BY\n" +
                        "  \"fact_table__avg_radiation\" DESC\n" +
                        "LIMIT\n" +
                        "  10000;";
                assertQuery(query1)
                        .expectSize()
                        .noLeakCheck()
                        .returns(expectedResult);
                assertQuery(query1)
                        .noLeakCheck()
                        .withBatchPlan(batchJoinNoProj)
                        .assertsPlan("Encode sort light lo: 10000\n" +
                                "  keys: [fact_table__avg_radiation desc]\n" +
                                "    GroupBy vectorized: false\n" +
                                "      keys: [dim_ap_temperature__category,fact_table__date_time_day]\n" +
                                "      values: [avg(fact_table.radiation),avg(fact_table.energy_power)]\n" +
                                "        Hash " + joinType + " Outer Join Light\n" +
                                "          condition: dim_ap_temperature.id=fact_table.id_aparent_temperature\n" +
                                "            PageFrame\n" +
                                "                Row forward scan\n" +
                                "                Frame forward scan on: fact_table\n" +
                                "            Hash\n" +
                                "                PageFrame\n" +
                                "                    Row forward scan\n" +
                                "                    Frame forward scan on: dim_apTemperature\n");

                // With no aliases in GROUP BY clause - 1
                final String query2 = "SELECT\n" +
                        "  \"dim_ap_temperature\".category \"dim_ap_temperature__category\",\n" +
                        "  timestamp_floor('d', to_timezone(\"fact_table\".date_time, 'UTC')) \"fact_table__date_time_day\",\n" +
                        "  avg(\"fact_table\".radiation) \"fact_table__avg_radiation\",\n" +
                        "  avg(\"fact_table\".energy_power) \"fact_table__energy_power\"\n" +
                        "FROM\n" +
                        "  fact_table AS \"fact_table\"\n" +
                        "  " + joinType + " JOIN dim_apTemperature AS \"dim_ap_temperature\" ON \"fact_table\".id_aparent_temperature = \"dim_ap_temperature\".id\n" +
                        "GROUP BY\n" +
                        "  \"dim_ap_temperature\".category,\n" +
                        "  timestamp_floor('d', to_timezone(\"fact_table\".date_time, 'UTC'))\n" +
                        "ORDER BY\n" +
                        "  \"fact_table__avg_radiation\" DESC\n" +
                        "LIMIT\n" +
                        "  10000;";
                assertQuery(query2)
                        .expectSize()
                        .noLeakCheck()
                        .returns(expectedResult);
                assertQuery(query2)
                        .noLeakCheck()
                        .withBatchPlan(batchJoinWithProj)
                        .assertsPlan("Encode sort light lo: 10000\n" +
                                "  keys: [fact_table__avg_radiation desc]\n" +
                                "    SelectedRecord\n" +
                                "        GroupBy vectorized: false\n" +
                                "          keys: [category,timestamp_floor]\n" +
                                "          values: [avg(fact_table.radiation),avg(fact_table.energy_power)]\n" +
                                "            Hash " + joinType + " Outer Join Light\n" +
                                "              condition: dim_ap_temperature.id=fact_table.id_aparent_temperature\n" +
                                "                PageFrame\n" +
                                "                    Row forward scan\n" +
                                "                    Frame forward scan on: fact_table\n" +
                                "                Hash\n" +
                                "                    PageFrame\n" +
                                "                        Row forward scan\n" +
                                "                        Frame forward scan on: dim_apTemperature\n");

                // With no aliases in GROUP BY clause - 2
                final String query3 = "SELECT\n" +
                        "  category \"dim_ap_temperature__category\",\n" +
                        "  timestamp_floor('d', to_timezone(date_time, 'UTC')) \"fact_table__date_time_day\",\n" +
                        "  avg(radiation) \"fact_table__avg_radiation\",\n" +
                        "  avg(energy_power) \"fact_table__energy_power\"\n" +
                        "FROM\n" +
                        "  fact_table AS \"fact_table\"\n" +
                        "  " + joinType + " JOIN dim_apTemperature AS \"dim_ap_temperature\" ON \"fact_table\".id_aparent_temperature = \"dim_ap_temperature\".id\n" +
                        "GROUP BY\n" +
                        "  category,\n" +
                        "  timestamp_floor('d', to_timezone(date_time, 'UTC'))\n" +
                        "ORDER BY\n" +
                        "  \"fact_table__avg_radiation\" DESC\n" +
                        "LIMIT\n" +
                        "  10000;";
                assertQuery(query3)
                        .expectSize()
                        .noLeakCheck()
                        .returns(expectedResult);
                assertQuery(query3)
                        .noLeakCheck()
                        .withBatchPlan(batchJoinWithProj)
                        .assertsPlan("Encode sort light lo: 10000\n" +
                                "  keys: [fact_table__avg_radiation desc]\n" +
                                "    SelectedRecord\n" +
                                "        GroupBy vectorized: false\n" +
                                "          keys: [category,timestamp_floor]\n" +
                                "          values: [avg(fact_table.radiation),avg(fact_table.energy_power)]\n" +
                                "            Hash " + joinType + " Outer Join Light\n" +
                                "              condition: dim_ap_temperature.id=fact_table.id_aparent_temperature\n" +
                                "                PageFrame\n" +
                                "                    Row forward scan\n" +
                                "                    Frame forward scan on: fact_table\n" +
                                "                Hash\n" +
                                "                    PageFrame\n" +
                                "                        Row forward scan\n" +
                                "                        Frame forward scan on: dim_apTemperature\n");

                // Without GROUP BY clause
                final String query4 = "SELECT\n" +
                        "  \"dim_ap_temperature\".category \"dim_ap_temperature__category\",\n" +
                        "  timestamp_floor('d', to_timezone(\"fact_table\".date_time, 'UTC')) \"fact_table__date_time_day\",\n" +
                        "  avg(\"fact_table\".radiation) \"fact_table__avg_radiation\",\n" +
                        "  avg(\"fact_table\".energy_power) \"fact_table__energy_power\"\n" +
                        "FROM\n" +
                        "  fact_table AS \"fact_table\"\n" +
                        "  " + joinType + " JOIN dim_apTemperature AS \"dim_ap_temperature\" ON \"fact_table\".id_aparent_temperature = \"dim_ap_temperature\".id\n" +
                        "ORDER BY\n" +
                        "  \"fact_table__avg_radiation\" DESC\n" +
                        "LIMIT\n" +
                        "  10000;";
                assertQuery(query4)
                        .expectSize()
                        .noLeakCheck()
                        .returns(expectedResult);
                assertQuery(query4)
                        .noLeakCheck()
                        .withBatchPlan(batchJoinNoProj)
                        .assertsPlan("Encode sort light lo: 10000\n" +
                                "  keys: [fact_table__avg_radiation desc]\n" +
                                "    GroupBy vectorized: false\n" +
                                "      keys: [dim_ap_temperature__category,fact_table__date_time_day]\n" +
                                "      values: [avg(fact_table.radiation),avg(fact_table.energy_power)]\n" +
                                "        Hash " + joinType + " Outer Join Light\n" +
                                "          condition: dim_ap_temperature.id=fact_table.id_aparent_temperature\n" +
                                "            PageFrame\n" +
                                "                Row forward scan\n" +
                                "                Frame forward scan on: fact_table\n" +
                                "            Hash\n" +
                                "                PageFrame\n" +
                                "                    Row forward scan\n" +
                                "                    Frame forward scan on: dim_apTemperature\n");
            }
        });
    }

    @Test
    public void testGroupByWithNonConstantSelectClauseExpression() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, rnd.nextInt(4));
        allowFunctionMemoization();
        assertMemoryLeak(() -> {
            execute("create table t as (" +
                    "    select 1 as l, 'a' as s " +
                    "    union all " +
                    "    select 1, 'a' )");

            String query = "select l,s,rnd_int(0,1,0)/10 from t group by l,s";
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Projection     |       |       1 |
                            |  1 | └─Group By     |       |       1 |
                            |  2 |   └─Table Scan | t     |       1 |
                            -----------------------------------------
                            
                              0 - columns: [l, s, rnd_int(0, 1, 0) / 10 AS column]
                              1 - keys: [l, s]
                                  values: []
                            """)
                    .assertsPlan("""
                            VirtualRecord
                              functions: [l,s,memoize(rnd_int(0,1,0)/10)]
                                Async Group By workers: 1
                                  keys: [l,s]
                                  filter: null
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t
                            """);
            assertQuery(query)
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            l\ts\tcolumn
                            1\ta\t0
                            """);
        });
    }

    @Test
    public void testGroupByWithTimestampKey() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, rnd.nextInt(4));

        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE foo (
                      timestamp TIMESTAMP,
                      bar INT
                    ) TIMESTAMP (timestamp)
                    PARTITION BY DAY;""");
            execute("INSERT INTO foo VALUES ('2020', 0);");
            String query = """
                    SELECT
                      timestamp AS time,
                      TO_STR(timestamp, 'yyyy-MM-dd'),
                      SUM(1)\s
                    FROM foo;""";
            assertQuery(query)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            time\tTO_STR\tSUM
                            2020-01-01T00:00:00.000000Z\t2020-01-01\t1
                            """);
        });
    }

    @Test
    public void testIntegerSumPassesThroughLongMin() throws Exception {
        // -9223372036854775807 + (-1) + 5 is -9223372036854775803 in 64-bit arithmetic, in every order, and the six
        // values of both keys sum to 10 modulo 2^64: a running sum that passes through Long.MIN_VALUE, the NULL of
        // LONG, is still a sum on every path of the batch engine, and in the vectorized keyed aggregates of the legacy
        // engine, which take parallel GROUP BY. The functions of the legacy engine take such a partial sum for NULL, so
        // its other paths differ. A group without values is NULL.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (i INT, k SYMBOL, l LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                        (1, 'a', -9_223_372_036_854_775_807, '2024-01-01T00:00:00'),
                        (1, 'a', -1, '2024-01-01T00:00:01'),
                        (1, 'a', 5, '2024-01-01T00:00:02'),
                        (2, 'b', 5, '2024-01-01T00:00:03'),
                        (2, 'b', -9_223_372_036_854_775_807, '2024-01-01T00:00:04'),
                        (2, 'b', -1, '2024-01-01T00:00:05'),
                        (3, 'c', NULL, '2024-01-01T00:00:06')
                    """);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            for (int i = 0; i < 3; i++) {
                final boolean isBatch = i < 2;
                sqlExecutionContext.setQueryEngine(isBatch ? QueryEngine.BATCH : QueryEngine.LEGACY);
                sqlExecutionContext.setParallelGroupByEnabled(i > 0);
                try {
                    for (String argument : isBatch ? new String[]{"l", "l + 0"} : new String[]{"l"}) {
                        assertQuery("SELECT i, sum(" + argument + ") s FROM t ORDER BY i").noLeakCheck().inferRandomAccess().sizeMayVary()
                                .returns("i\ts\n1\t-9223372036854775803\n2\t-9223372036854775803\n3\tnull\n");
                        assertQuery("SELECT k, sum(" + argument + ") s FROM t ORDER BY k").noLeakCheck().inferRandomAccess().sizeMayVary()
                                .returns("k\ts\na\t-9223372036854775803\nb\t-9223372036854775803\nc\tnull\n");
                        if (isBatch) {
                            assertQuery("SELECT sum(" + argument + ") s FROM t WHERE i < 3")
                                    .noLeakCheck()
                                    .expectSize()
                                    .noRandomAccess()
                                    .returns("s\n10\n");
                            assertQuery("SELECT ts, sum(" + argument + ") s FROM t SAMPLE BY 3s ALIGN TO FIRST OBSERVATION")
                                    .noLeakCheck()
                                    .timestamp("ts")
                                    .noRandomAccess()
                                    .returns("""
                                            ts\ts
                                            2024-01-01T00:00:00.000000Z\t-9223372036854775803
                                            2024-01-01T00:00:03.000000Z\t-9223372036854775803
                                            2024-01-01T00:00:06.000000Z\tnull
                                            """);
                        }
                    }
                } finally {
                    sqlExecutionContext.setParallelGroupByEnabled(configuration.isSqlParallelGroupByEnabled());
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testSumOfOppositeInfinitiesIsNull() throws Exception {
        // Infinity + -Infinity is NaN, and so is every sum that adds to it, whatever values follow and however the plan
        // splits the rows: keys 1, across partitions, and 2, within one, are NULL though 5.0 is their last value. Key 3
        // has no value and key 4 adds up to 5.0. A NULL is one value, however it came about, so grouping the sums gives
        // it one group. SQL folds an infinite constant to NaN, so the writer stores the values.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (i INT, l LONG, k SYMBOL, d DOUBLE, f FLOAT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final double inf = Double.POSITIVE_INFINITY;
            final double[][] rows = {
                    {1, inf, 1}, {2, inf, 1}, {2, -inf, 1}, {2, 5.0, 1}, {4, 2.0, 1},
                    {1, -inf, 2}, {3, Double.NaN, 2}, {4, Double.NaN, 2},
                    {1, 5.0, 3}, {4, 3.0, 3}
            };
            try (TableWriter writer = getWriter("t")) {
                for (double[] r : rows) {
                    final TableWriter.Row row = writer.newRow(MicrosTimestampDriver.floor("2024-01-0" + (int) r[2]));
                    row.putInt(0, (int) r[0]);
                    row.putLong(1, (long) r[0]);
                    row.putSym(2, String.valueOf((int) r[0]));
                    row.putDouble(3, r[1]);
                    row.putFloat(4, (float) r[1]);
                    row.append();
                }
                writer.commit();
            }
            // one partition, whose rows a plan reads as one frame
            execute("CREATE TABLE u AS (SELECT * FROM t)");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            for (QueryEngine queryEngine : QueryEngine.values()) {
                sqlExecutionContext.setQueryEngine(queryEngine);
                try {
                    for (boolean isParallel : new boolean[]{true, false}) {
                        sqlExecutionContext.setParallelGroupByEnabled(isParallel);
                        for (String table : new String[]{"t", "u"}) {
                            for (String v : new String[]{"d", "f", "d + 0", "f * 1"}) {
                                for (String key : new String[]{"i", "l", "k"}) {
                                    assertQuery("SELECT " + key + " k, sum(" + v + ") s FROM " + table + " ORDER BY k")
                                            .noLeakCheck()
                                            .inferRandomAccess()
                                            .sizeMayVary()
                                            .returns("k\ts\n1\tnull\n2\tnull\n3\tnull\n4\t5.0\n");
                                    assertQuery("SELECT s, count() c FROM (SELECT " + key + ", sum(" + v + ") s FROM " + table + ") ORDER BY c")
                                            .noLeakCheck()
                                            .inferRandomAccess()
                                            .sizeMayVary()
                                            .returns("s\tc\n5.0\t1\nnull\t3\n");
                                }
                                for (int i = 1; i < 5; i++) {
                                    assertQuery("SELECT sum(" + v + ") s FROM " + table + " WHERE i = " + i)
                                            .noLeakCheck()
                                            .inferRandomAccess()
                                            .sizeMayVary()
                                            .returns(i == 4 ? "s\n5.0\n" : "s\nnull\n");
                                }
                            }
                        }
                        assertQuery("SELECT ts, sum(d) s, sum(f) t FROM t SAMPLE BY 10d ALIGN TO FIRST OBSERVATION")
                                .noLeakCheck()
                                .timestamp("ts")
                                .inferRandomAccess()
                                .sizeMayVary()
                                .returns("ts\ts\tt\n2024-01-01T00:00:00.000000Z\tnull\tnull\n");
                        for (String fn : new String[]{"sum", "avg", "ksum", "nsum"}) {
                            final boolean isCompensated = "ksum".equals(fn) || "nsum".equals(fn);
                            final String nonNull = "avg".equals(fn) ? "2.5" : "5.0";
                            assertQuery("SELECT s, count() c FROM (SELECT i, " + fn + "(d) s FROM t) ORDER BY c")
                                    .noLeakCheck()
                                    .inferRandomAccess()
                                    .sizeMayVary()
                                    .returns(isCompensated
                                            ? "s\tc\nnull\t1\n" + nonNull + "\t3\n"
                                            : "s\tc\n" + nonNull + "\t1\nnull\t3\n");
                            try (RecordCursorFactory factory = select("SELECT i, " + fn + "(d) s FROM t ORDER BY i");
                                 RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                final Record rec = cursor.getRecord();
                                int nanCount = 0;
                                while (cursor.hasNext()) {
                                    final double val = rec.getDouble(1);
                                    if (Double.isNaN(val)) {
                                        Assert.assertEquals(
                                                queryEngine + " " + fn + " non-canonical NaN",
                                                Double.doubleToRawLongBits(Double.NaN),
                                                Double.doubleToRawLongBits(val)
                                        );
                                        nanCount++;
                                    }
                                }
                                Assert.assertEquals(isCompensated ? 1 : 3, nanCount);
                            }
                        }
                    }
                } finally {
                    sqlExecutionContext.setParallelGroupByEnabled(configuration.isSqlParallelGroupByEnabled());
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testKeyedVectorizedNullKeyWrapUpOfSumAndAvg() throws Exception {
        assertMemoryLeak(() -> {
            final ObjList<String> ddl = new ObjList<>();
            final ObjList<String> queries = new ObjList<>();
            final ObjList<String> expected = new ObjList<>();
            nullKeyWrapUpCase(ddl, queries, expected);
            for (int i = 0, n = ddl.size(); i < n; i++) {
                execute(ddl.getQuick(i));
            }
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            for (QueryEngine queryEngine : QueryEngine.values()) {
                sqlExecutionContext.setQueryEngine(queryEngine);
                try {
                    for (int i = 0, n = queries.size(); i < n; i++) {
                        final String query = queries.getQuick(i);
                        assertQuery(query).noLeakCheck()
                                .withBatchPlanContaining("Group By")
                                .assertsPlanContaining("GroupBy vectorized: true");
                        if (queryEngine == QueryEngine.LEGACY) {
                            assertQuery(query).noLeakCheck().expectSize().inferRandomAccess().returns(expected.getQuick(i));
                        } else {
                            assertQuery(query).noLeakCheck().inferRandomAccess().returns(expected.getQuick(i));
                        }
                    }
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testKeyedVectorizedNullKeyWrapUpOfSumAndAvgInParallel() throws Exception {
        // four workers, each with a map of its own, which the group by merges before it wraps them up
        assertMemoryLeak(() -> TestUtils.execute(new TestWorkerPool(4), (db, compiler, ctx) -> {
            final ObjList<String> ddl = new ObjList<>();
            final ObjList<String> queries = new ObjList<>();
            final ObjList<String> expected = new ObjList<>();
            nullKeyWrapUpCase(ddl, queries, expected);
            for (int i = 0, n = ddl.size(); i < n; i++) {
                db.execute(ddl.getQuick(i), ctx);
            }
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(db, 4).with(ctx.getSecurityContext())) {
                // a frame of a row, so that each worker aggregates some
                context.changePageFrameSizes(1, 1);
                final StringSink sink = new StringSink();
                for (int i = 0, n = queries.size(); i < n; i++) {
                    final String query = queries.getQuick(i);
                    final String expectedPlan = context.getQueryEngine() == QueryEngine.BATCH
                            // 1-arg TestWorkerPool uses WorkerPoolMode.LEGACY without a fiber host, so BATCH plans a 1-worker Group By.
                            ? "Group By"
                            : "GroupBy vectorized: true workers: 4";
                    TestUtils.assertContains(TestUtils.printSqlToString(db, context, "EXPLAIN " + query, sink), expectedPlan);
                    TestUtils.assertEquals(query, expected.getQuick(i), TestUtils.printSqlToString(db, context, query, sink));
                }
            }
        }, configuration, LOG));
    }

    @Test
    public void testKeyedVectorizedShortColumnTops() throws Exception {
        assertMemoryLeak(() -> {
            // v SHORT, k2 and k3 added once the first day holds rows, which read v 0 and k2 and k3 NULL
            execute("CREATE TABLE t (k SYMBOL, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('a', 1, '2024-01-01T00:00'), ('b', 2, '2024-01-01T01:00'), ('a', 3, '2024-01-01T02:00'), (NULL, 4, '2024-01-01T03:00')");
            execute("ALTER TABLE t ADD COLUMN v SHORT");
            execute("ALTER TABLE t ADD COLUMN k2 SYMBOL");
            execute("ALTER TABLE t ADD COLUMN k3 SYMBOL");
            execute("""
                    INSERT INTO t VALUES
                    ('a', 5, '2024-01-02T00:00', 10, 'p', 'p'),
                    ('b', 6, '2024-01-02T01:00', -20, 'q', 'q'),
                    ('a', 7, '2024-01-02T02:00', 30, 'p', 'p'),
                    ('c', 8, '2024-01-02T03:00', -5, 'q', NULL)""");
            execute("INSERT INTO t VALUES ('a', 9, '2024-01-03T00:00', 5, 'q', 'q'), ('b', 10, '2024-01-03T01:00', 7, 'p', 'p')");
            // v SHORT and k added once the first day holds rows, then rows of v all above or all below 0
            for (String table : new String[]{"pos", "neg"}) {
                execute("CREATE TABLE " + table + " (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                execute("INSERT INTO " + table + " VALUES ('2024-01-01T00:00'), ('2024-01-01T01:00')");
                execute("ALTER TABLE " + table + " ADD COLUMN v SHORT");
                execute("ALTER TABLE " + table + " ADD COLUMN k SYMBOL");
            }
            execute("INSERT INTO pos VALUES ('2024-01-02T00:00', 3, NULL), ('2024-01-02T01:00', 5, 'p')");
            execute("INSERT INTO neg VALUES ('2024-01-02T00:00', -3, NULL), ('2024-01-02T01:00', -5, 'p')");
            // k SYMBOL added once the first day holds rows of v below 0
            execute("CREATE TABLE late_key (v SHORT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO late_key VALUES (-3, '2024-01-01T00:00'), (-5, '2024-01-01T01:00')");
            execute("ALTER TABLE late_key ADD COLUMN k SYMBOL");
            execute("INSERT INTO late_key VALUES (2, '2024-01-02T00:00', 'p')");
            final String[][] queries = {
                    // NULL: 0; a: 0, 0, 10, 30, 5; b: 0, -20, 7; c: -5, which max finds once sum added c
                    {
                            "SELECT k, sum(v), avg(v), min(v), max(v) FROM t ORDER BY k",
                            """
                            k\tsum\tavg\tmin\tmax
                            \t0\t0.0\t0\t0
                            a\t45\t9.0\t0\t30
                            b\t-13\t-4.333333333333333\t-20\t7
                            c\t-5\t-5.0\t-5\t-5
                            """
                    },
                    // the key a column top too, whose rows the NULL key takes: NULL: 0, 0, 0, 0; p: 10, 30, 7; q: -20, -5, 5
                    {
                            "SELECT k2, sum(v), avg(v), min(v), max(v) FROM t ORDER BY k2",
                            """
                            k2\tsum\tavg\tmin\tmax
                            \t0\t0.0\t0\t0
                            p\t47\t15.666666666666666\t7\t30
                            q\t-20\t-6.666666666666667\t-20\t5
                            """
                    },
                    // sum alone adds the NULL key of the column tops
                    {
                            "SELECT k2, sum(v) FROM t ORDER BY k2",
                            """
                            k2\tsum
                            \t0
                            p\t47
                            q\t-20
                            """
                    },
                    // the NULL key of the column tops and of a NULL value: NULL: 0, 0, 0, 0, -5; p: 10, 30, 7; q: -20, 5
                    {
                            "SELECT k3, sum(v), avg(v), min(v), max(v) FROM t ORDER BY k3",
                            """
                            k3\tsum\tavg\tmin\tmax
                            \t-5\t-1.0\t-5\t0
                            p\t47\t15.666666666666666\t7\t30
                            q\t-15\t-7.5\t-20\t5
                            """
                    },
                    // the hour of ts, a key of its own kind: 0: 0, 10, 5; 1: 0, -20, 7; 2: 0, 30; 3: 0, -5
                    {
                            "SELECT hour(ts) h, sum(v), avg(v), min(v), max(v) FROM t ORDER BY h",
                            """
                            h\tsum\tavg\tmin\tmax
                            0\t15\t5.0\t0\t10
                            1\t-13\t-4.333333333333333\t-20\t7
                            2\t30\t15.0\t0\t30
                            3\t-5\t-2.5\t-5\t0
                            """
                    },
                    // NULL: 0, 0, 3; p: 5
                    {
                            "SELECT k, sum(v), avg(v), min(v), max(v) FROM pos ORDER BY k",
                            """
                            k\tsum\tavg\tmin\tmax
                            \t3\t1.0\t0\t3
                            p\t5\t5.0\t5\t5
                            """
                    },
                    // NULL: 0, 0, -3; p: -5
                    {
                            "SELECT k, sum(v), avg(v), min(v), max(v) FROM neg ORDER BY k",
                            """
                            k\tsum\tavg\tmin\tmax
                            \t-3\t-1.0\t-3\t0
                            p\t-5\t-5.0\t-5\t-5
                            """
                    },
                    // the NULL key only of the column top of k, which min adds and max finds: NULL: -3, -5; p: 2
                    {
                            "SELECT k, min(v), max(v) FROM late_key ORDER BY k",
                            """
                            k\tmin\tmax
                            \t-5\t-3
                            p\t2\t2
                            """
                    }
            };
            for (boolean isParquet : new boolean[]{false, true}) {
                if (isParquet) {
                    // the first day's Parquet file holds v, NULL in each of its rows
                    for (String table : new String[]{"t", "pos", "neg", "late_key"}) {
                        execute("ALTER TABLE " + table + " CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
                    }
                }
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                for (QueryEngine queryEngine : QueryEngine.values()) {
                    sqlExecutionContext.setQueryEngine(queryEngine);
                    try {
                        for (String[] query : queries) {
                            assertQuery(query[0]).noLeakCheck()
                                    .withBatchPlanContaining("Group By")
                                    .assertsPlanContaining("GroupBy vectorized: true");
                            if (queryEngine == QueryEngine.LEGACY) {
                                // the vectorized group by knows its rows once it aggregated every frame
                                assertQuery(query[0]).noLeakCheck().expectSize().inferRandomAccess().returns(query[1]);
                            } else {
                                assertQuery(query[0]).noLeakCheck().inferRandomAccess().returns(query[1]);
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
    public void testKeyedVectorizedShortColumnTopsInParallel() throws Exception {
        assertMemoryLeak(() -> TestUtils.execute(new TestWorkerPool(4), (db, compiler, ctx) -> {
            // 6_000 rows of the first day, written before v SHORT, whose rows read 0, then 2_000 rows of the next days
            db.execute("CREATE TABLE t AS (SELECT ('k' || (x % 5))::SYMBOL k, (x * 10_000_000)::TIMESTAMP ts FROM long_sequence(6_000)) "
                    + "TIMESTAMP(ts) PARTITION BY DAY", ctx);
            db.execute("ALTER TABLE t ADD COLUMN v SHORT", ctx);
            db.execute("INSERT INTO t SELECT ('k' || (x % 7))::SYMBOL, (86_400_000_000 + x * 100_000_000)::TIMESTAMP, (x % 9 - 4)::SHORT "
                    + "FROM long_sequence(2_000)", ctx);
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(db, 4).with(ctx.getSecurityContext())) {
                // frames of a few rows, which the four workers aggregate at once, most of them column tops; then a frame a
                // partition, whose column top takes more than one block of zeros
                for (int frameRows : new int[]{64, 100_000}) {
                    context.changePageFrameSizes(Math.min(frameRows, 10_000), frameRows);
                    for (String key : new String[]{"k", "hour(ts)"}) {
                        final String query = "SELECT " + key + " key, sum(v) s, avg(v) a, min(v) mn, max(v) mx FROM t ORDER BY key";
                        final String expectedPlan = context.getQueryEngine() == QueryEngine.BATCH
                                // 1-arg TestWorkerPool uses WorkerPoolMode.LEGACY without a fiber host, so BATCH plans a 1-worker Group By.
                                ? "Group By"
                                : "GroupBy vectorized: true workers: 4";
                        TestUtils.assertContains(TestUtils.printSqlToString(db, context, "EXPLAIN " + query, new StringSink()), expectedPlan);
                        // the INT values of v take the row-by-row group by, which reads the column tops as SHORT does
                        TestUtils.assertSqlCursors(compiler, context,
                                "SELECT " + key + " key, sum(v::INT) s, avg(v::INT) a, min(v::INT) mn, max(v::INT) mx FROM t ORDER BY key", query, LOG);
                    }
                }
            }
        }, configuration, LOG));
    }

    @Test
    public void testHavingAggregateOnlyInHaving() throws Exception {
        assertMemoryLeak(() -> {
            createHavingTable();
            assertQuery("SELECT sym, max(x) FROM t GROUP BY sym HAVING min(x) >= 2 ORDER BY sym")
                    .noLeakCheck()
                    .returns("""
                            sym\tmax
                            \t3
                            b\t7
                            """);
            assertQuery("SELECT sym FROM t GROUP BY sym HAVING abs(sum(x) - 10) < 3")
                    .noLeakCheck()
                    .returns("""
                            sym
                            b
                            """);
            assertQuery("SELECT sym, count() FROM t GROUP BY sym HAVING sum(CASE WHEN x > 2 THEN 1 ELSE 0 END) > 0 ORDER BY sym")
                    .noLeakCheck()
                    .returns("""
                            sym\tcount
                            \t1
                            b\t2
                            """);
            assertQuery("SELECT sym FROM t GROUP BY sym HAVING count(DISTINCT x) = 2 ORDER BY sym")
                    .noLeakCheck()
                    .returns("""
                            sym
                            a
                            b
                            """);
            assertQuery("SELECT sym, count() FROM t GROUP BY sym HAVING count(*) > 1 AND count() < 3 ORDER BY sym")
                    .noLeakCheck()
                    .returns("""
                            sym\tcount
                            a\t2
                            b\t2
                            """);
        });
    }

    @Test
    public void testHavingAliases() throws Exception {
        assertMemoryLeak(() -> {
            createHavingTable();
            // an alias that a non-grouped input column shares reads the selected value
            assertQuery("SELECT sym, sum(x) x FROM t GROUP BY sym HAVING x > 3 ORDER BY sym")
                    .noLeakCheck()
                    .returns("""
                            sym\tx
                            b\t12
                            """);
            // a grouping key reads the key, whatever value an alias of its name selects
            assertQuery("SELECT sym k, count() sym FROM t GROUP BY k HAVING sym = 'a'")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tsym
                            a\t2
                            """);
            // an aggregate reads its input, not an alias
            assertQuery("SELECT sym, count() x FROM t GROUP BY sym HAVING sum(x) > 3")
                    .noLeakCheck()
                    .returns("""
                            sym\tx
                            b\t2
                            """);
            assertQuery("SELECT sym, count() \"my c\" FROM t GROUP BY sym HAVING \"my c\" > 1 ORDER BY sym")
                    .noLeakCheck()
                    .returns("""
                            sym\tmy c
                            a\t2
                            b\t2
                            """);
            assertQuery("SELECT sym, max(x) - min(x) r FROM t GROUP BY sym HAVING r > 0 AND max(x) > 3")
                    .noLeakCheck()
                    .returns("""
                            sym\tr
                            b\t2
                            """);
            assertQuery("SELECT x % 2 k, sum(x) FROM t WHERE x IS NOT NULL GROUP BY k HAVING k > 0")
                    .noLeakCheck()
                    .returns("""
                            k\tsum
                            1\t16
                            """);
            assertQuery("SELECT x % 2 k, sum(x) FROM t WHERE x IS NOT NULL GROUP BY 1 HAVING x % 2 > 0")
                    .noLeakCheck()
                    .returns("""
                            k\tsum
                            1\t16
                            """);
            assertQuery("SELECT sym, count() FROM t tt GROUP BY sym HAVING tt.sym = 'a'")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sym\tcount
                            a\t2
                            """);
            assertQuery("SELECT sym, count() FROM t tt GROUP BY sym HAVING t.sym = 'a'")
                    .noLeakCheck()
                    .fails(50, "Invalid table name or alias");
            // a qualified name is never an alias
            assertQuery("SELECT sym, sum(x) x FROM t GROUP BY sym HAVING t.x > 3")
                    .noLeakCheck()
                    .fails(48, "column must appear in GROUP BY clause or aggregate function");
        });
    }

    @Test
    public void testHavingAliasesInArguments() throws Exception {
        assertMemoryLeak(() -> {
            createHavingTable();
            final String smallAndLarge = """
                    sym\ts
                    \t3
                    a\t3
                    b\t12
                    """;
            final String large = """
                    sym\ts
                    b\t12
                    """;
            assertQuery("SELECT sym, sum(x) s FROM t GROUP BY sym HAVING s BETWEEN 3 AND 12 ORDER BY sym")
                    .noLeakCheck()
                    .returns(smallAndLarge);
            assertQuery("SELECT sym, sum(x) s FROM t GROUP BY sym HAVING 5 BETWEEN 4 AND s ORDER BY sym")
                    .noLeakCheck()
                    .returns(large);
            assertQuery("SELECT sym, sum(x) s FROM t GROUP BY sym HAVING s IN (3, 12) ORDER BY sym")
                    .noLeakCheck()
                    .returns(smallAndLarge);
            assertQuery("SELECT sym, sum(x) s FROM t GROUP BY sym HAVING coalesce(s, 0, 1) > 3 ORDER BY sym")
                    .noLeakCheck()
                    .returns(large);
            assertQuery("SELECT sym, sum(x) s FROM t GROUP BY sym HAVING CASE s WHEN 12 THEN true ELSE false END ORDER BY sym")
                    .noLeakCheck()
                    .returns(large);
            assertQuery("SELECT sym, sum(x) s FROM t GROUP BY sym HAVING CASE WHEN s > 3 THEN true ELSE false END ORDER BY sym")
                    .noLeakCheck()
                    .returns(large);
        });
    }

    @Test
    public void testHavingAliasesOfComputedValues() throws Exception {
        // HAVING filters the values the select list shows, as WHERE does over the query as a derived table
        assertMemoryLeak(() -> {
            createHavingTable();
            // 3,000,000,000 and 4,000,000,000 overflow INT, their sum in LONG does not
            execute("CREATE TABLE big (g INT, i INT)");
            execute("INSERT INTO big VALUES (1, 3_000_000), (1, 4_000_000), (2, 5)");
            assertQuery("SELECT g, sum(i * 1000) s FROM big GROUP BY g HAVING count() > 1")
                    .noLeakCheck()
                    .returns("""
                            g\ts
                            1\t7000000000
                            """);
            assertQuery("SELECT g, sum(i * 1000) s FROM big GROUP BY g HAVING s > 5000")
                    .noLeakCheck()
                    .returns("""
                            g\ts
                            1\t7000000000
                            """);
            assertQuery("SELECT g FROM big GROUP BY g HAVING sum(i * 1000) > 5000")
                    .noLeakCheck()
                    .returns("""
                            g
                            1
                            """);

            // one evaluation of a volatile call per group
            assertQuery("SELECT count() c FROM (SELECT x, rnd_double() r FROM long_sequence(1_000) GROUP BY x HAVING r > 0.5) WHERE r <= 0.5")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("c\n0\n");
            assertQuery("SELECT count() BETWEEN 1 AND 999 c FROM (SELECT x, rnd_double() r FROM long_sequence(1_000) GROUP BY x HAVING r > 0.5)")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("c\ntrue\n");

            // an alias read twice
            assertQuery("SELECT sym, count() + abs(5) r FROM t GROUP BY sym HAVING r > 6 OR r <= 6 ORDER BY sym")
                    .noLeakCheck()
                    .returns("""
                            sym\tr
                            \t6
                            a\t7
                            b\t7
                            c\t6
                            """);
            assertQuery("SELECT sym, max(x) - min(x) d, sum(x) + 1 s FROM t GROUP BY sym HAVING s > 3 AND d < 2 AND s < 10 ORDER BY s, d DESC")
                    .noLeakCheck()
                    .returns("""
                            sym\td\ts
                            a\t1\t4
                            \t0\t4
                            """);

            // ORDER BY reads an aggregate that neither the select list nor HAVING reads
            assertQuery("SELECT sym, sum(x) + 1 s FROM t GROUP BY sym HAVING s > 3 ORDER BY min(x) + 0")
                    .noLeakCheck()
                    .returns("""
                            sym\ts
                            a\t4
                            \t4
                            b\t13
                            """);
            assertQuery("SELECT x::INT k, count() c FROM t GROUP BY x HAVING k > 3 ORDER BY k")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tc
                            5\t1
                            7\t1
                            """);

            // ORDER BY computes over the names it reads without HAVING, whichever name HAVING reads
            for (String having : new String[]{"d >= 0", "d >= 0 AND s > 0", "max(x) - min(x) >= 0"}) {
                for (String order : new String[]{"-s", "abs(s) DESC", "s + 1 DESC", "round(s::DOUBLE, 1) DESC", "-sum(x)"}) {
                    assertQuery("SELECT sym, sum(x) s, max(x) - min(x) d FROM t GROUP BY sym HAVING " + having + " ORDER BY " + order + ", sym")
                            .noLeakCheck()
                            .returns("""
                                    sym\ts\td
                                    b\t12\t2
                                    \t3\t0
                                    a\t3\t1
                                    """);
                }
                assertQuery("SELECT sym k, sum(x) s, max(x) - min(x) d FROM t GROUP BY sym HAVING " + having + " ORDER BY concat(k, 'z') DESC")
                        .noLeakCheck()
                        .returns("""
                                k\ts\td
                                \t3\t0
                                b\t12\t2
                                a\t3\t1
                                """);
            }

            // an error in the selected value points into the select list
            assertQuery("SELECT sym, nofunc(sym) a, count() FROM t GROUP BY sym HAVING a > 1")
                    .noLeakCheck()
                    .fails(12, "unknown function name: nofunc(SYMBOL)");
        });
    }

    @Test
    public void testHavingBindVariables() throws Exception {
        assertMemoryLeak(() -> {
            createHavingTable();
            final ObjList<BindVarTuple> cases = new ObjList<>();
            cases.add(BindVarTuple.ok("more than one row, not b", """
                    sym\tcount
                    a\t2
                    """, binds -> {
                binds.setLong(0, 1);
                binds.setStr(1, "b");
            }));
            cases.add(BindVarTuple.ok("any group, not a", """
                    sym\tcount
                    \t1
                    b\t2
                    c\t1
                    """, binds -> {
                binds.setLong(0, 0);
                binds.setStr(1, "a");
            }));
            assertQuery("SELECT sym, count() FROM t GROUP BY sym HAVING count() > $1 AND sym <> $2 ORDER BY sym")
                    .noLeakCheck()
                    .assertBinds(cases);

            cases.clear();
            cases.add(BindVarTuple.ok("true", """
                    sym\tcount
                    \t1
                    a\t2
                    b\t2
                    c\t1
                    """, binds -> binds.setBoolean(0, true)));
            cases.add(BindVarTuple.ok("false", "sym\tcount\n", binds -> binds.setBoolean(0, false)));
            assertQuery("SELECT sym, count() FROM t GROUP BY sym HAVING $1 ORDER BY sym")
                    .noLeakCheck()
                    .expectSize()
                    .assertBinds(cases);
        });
    }

    @Test
    public void testHavingBooleanKeys() throws Exception {
        // HAVING repeats a boolean GROUP BY expression, as written or under NOT; the row with a NULL x differs from 5
        assertMemoryLeak(() -> {
            createHavingTable();
            final String isFive = "SELECT x = 5 k, count() c FROM t GROUP BY x = 5 HAVING ";
            final String others = """
                    k\tc
                    false\t5
                    """;
            assertQuery(isFive + "x = 5")
                    .noLeakCheck()
                    .returns("""
                            k\tc
                            true\t1
                            """);
            assertQuery(isFive + "NOT (x = 5)")
                    .noLeakCheck()
                    .returns(others);
            assertQuery(isFive + "NOT k")
                    .noLeakCheck()
                    .returns(others);
            assertQuery(isFive + "NOT (x = 5 OR count() = 1)")
                    .noLeakCheck()
                    .returns(others);
            assertQuery(isFive + "NOT (NOT (x = 5))")
                    .noLeakCheck()
                    .returns("""
                            k\tc
                            true\t1
                            """);

            final String isNotFive = "SELECT x <> 5 k, count() c FROM t GROUP BY x <> 5 HAVING ";
            assertQuery(isNotFive + "x <> 5")
                    .noLeakCheck()
                    .returns("""
                            k\tc
                            true\t5
                            """);
            assertQuery(isNotFive + "NOT (x <> 5)")
                    .noLeakCheck()
                    .returns("""
                            k\tc
                            false\t1
                            """);
            assertQuery("SELECT NOT (x = 5) k, count() c FROM t GROUP BY NOT (x = 5) HAVING NOT (x = 5)")
                    .noLeakCheck()
                    .returns("""
                            k\tc
                            true\t5
                            """);

            final String conjunction = "SELECT (x > 2 AND sym = 'b') k, count() c FROM t GROUP BY x > 2 AND sym = 'b' HAVING ";
            assertQuery(conjunction + "x > 2 AND sym = 'b'")
                    .noLeakCheck()
                    .returns("""
                            k\tc
                            true\t2
                            """);
            assertQuery(conjunction + "NOT (x > 2 AND sym = 'b')")
                    .noLeakCheck()
                    .returns("""
                            k\tc
                            false\t4
                            """);

            // no key repeats x = 5 here, so x reads the alias, which counts 5 rows that differ from 5 and 1 other
            final String oneRow = """
                    k\tx
                    false\t1
                    """;
            final String shadowed = "SELECT x <> 5 k, count() x FROM t GROUP BY x <> 5 HAVING ";
            assertQuery(shadowed + "NOT (x = 5)")
                    .noLeakCheck()
                    .returns(oneRow);
            assertQuery(shadowed + "(x = 5) = false")
                    .noLeakCheck()
                    .returns(oneRow);
            assertQuery(shadowed + "x <> 5")
                    .noLeakCheck()
                    .returns("""
                            k\tx
                            true\t5
                            """);

            // sum(x) is 5 in both groups, so reading the alias x in place of the key would drop both
            assertQuery("SELECT x = 5 k, sum(x) x FROM t WHERE x IN (2, 3, 5) GROUP BY x = 5 HAVING NOT (x = 5)")
                    .noLeakCheck()
                    .returns("""
                            k\tx
                            false\t5
                            """);
        });
    }

    @Test
    public void testHavingFiltersGroups() throws Exception {
        assertMemoryLeak(() -> {
            createHavingTable();
            assertQuery("SELECT sym, sum(x) FROM t GROUP BY sym HAVING sum(x) > 3 ORDER BY sym")
                    .noLeakCheck()
                    .returns("""
                            sym\tsum
                            b\t12
                            """);
            assertQuery("SELECT sym, count() c FROM t GROUP BY sym HAVING c > 1 ORDER BY sym")
                    .noLeakCheck()
                    .returns("""
                            sym\tc
                            a\t2
                            b\t2
                            """);
            assertQuery("SELECT sym FROM t GROUP BY sym HAVING count() = 1 ORDER BY sym")
                    .noLeakCheck()
                    .returns("sym\n\nc\n");
            assertQuery("SELECT sym, count() FROM t GROUP BY sym HAVING count() > 1 OR sym = 'c' ORDER BY sym")
                    .noLeakCheck()
                    .returns("""
                            sym\tcount
                            a\t2
                            b\t2
                            c\t1
                            """);
            assertQuery("SELECT sym, count() FROM t GROUP BY sym HAVING NOT (sym = 'a' OR count() = 1)")
                    .noLeakCheck()
                    .returns("""
                            sym\tcount
                            b\t2
                            """);
            assertQuery("SELECT sym, sum(x) FROM t GROUP BY sym HAVING sum(x) BETWEEN 3 AND 3 ORDER BY sym")
                    .noLeakCheck()
                    .returns("""
                            sym\tsum
                            \t3
                            a\t3
                            """);
            // a clause of many conditions
            final StringSink conditions = new StringSink();
            for (int i = 0; i < 50; i++) {
                conditions.put(i > 0 ? " OR " : "").put("sum(x) = ").put(i + 4).put(" AND sym <> 'a' AND count() = 2");
            }
            assertQuery("SELECT sym, sum(x) FROM t GROUP BY sym HAVING " + conditions)
                    .noLeakCheck()
                    .returns("""
                            sym\tsum
                            b\t12
                            """);
            assertSqlCursors(
                    "SELECT * FROM (SELECT sym, sum(x) s, count() c FROM t GROUP BY sym) WHERE s > 0 AND c < 2 ORDER BY sym",
                    "SELECT sym, sum(x) s, count() c FROM t GROUP BY sym HAVING sum(x) > 0 AND count() < 2 ORDER BY sym"
            );
            assertSqlCursors(
                    "SELECT * FROM (SELECT sym, sum(x) s FROM t GROUP BY sym) WHERE s <> 3 ORDER BY sym",
                    "SELECT sym, sum(x) s FROM t GROUP BY sym HAVING sum(x) <> 3 ORDER BY sym"
            );
            assertSqlCursors(
                    "SELECT sym, c FROM (SELECT sym, count() c, max(ts) m FROM t GROUP BY sym) WHERE m > '2024-01-01T12:00:00Z' ORDER BY sym",
                    "SELECT sym, count() c FROM t GROUP BY sym HAVING max(ts) > '2024-01-01T12:00:00Z' ORDER BY sym"
            );
        });
    }

    @Test
    public void testHavingInQueryContexts() throws Exception {
        assertMemoryLeak(() -> {
            createHavingTable();
            execute("CREATE TABLE u (sym SYMBOL, y INT)");
            execute("INSERT INTO u VALUES ('a', 10), ('b', 1), ('b', 2), ('c', 3), ('z', 99)");
            assertQuery("WITH g AS (SELECT sym, count() c FROM t GROUP BY sym HAVING count() > 1) SELECT * FROM g ORDER BY sym")
                    .noLeakCheck()
                    .returns("""
                            sym\tc
                            a\t2
                            b\t2
                            """);
            assertQuery("SELECT g.sym, c, y FROM (SELECT sym, count() c FROM t GROUP BY sym HAVING count() > 1) g JOIN u ON g.sym = u.sym ORDER BY g.sym, y")
                    .noLeakCheck()
                    .returns("""
                            sym\tc\ty
                            a\t2\t10
                            b\t2\t1
                            b\t2\t2
                            """);
            assertQuery("SELECT u.sym, y FROM u JOIN (SELECT sym FROM t GROUP BY sym HAVING count() = 1) g ON g.sym = u.sym")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            sym\ty
                            c\t3
                            """);
            assertQuery("SELECT t.sym, sum(y) FROM t JOIN u ON t.sym = u.sym GROUP BY t.sym HAVING sum(y) > 5 ORDER BY t.sym")
                    .noLeakCheck()
                    .returns("""
                            sym\tsum
                            a\t20
                            b\t6
                            """);
            assertQuery("SELECT * FROM u WHERE sym IN (SELECT sym FROM t GROUP BY sym HAVING count() > 1) ORDER BY sym, y")
                    .noLeakCheck()
                    .returns("""
                            sym\ty
                            a\t10
                            b\t1
                            b\t2
                            """);
            assertQuery("SELECT * FROM u WHERE y > (SELECT sum(x) FROM t HAVING sum(x) > 100)")
                    .noLeakCheck()
                    .returns("""
                            sym\ty
                            """);
            assertQuery("SELECT sym, count() FROM t GROUP BY sym HAVING count() > (SELECT count() FROM u WHERE y > 10) ORDER BY sym")
                    .noLeakCheck()
                    .returns("""
                            sym\tcount
                            a\t2
                            b\t2
                            """);
            assertQuery("SELECT sym, count() FROM t GROUP BY sym HAVING sym IN (SELECT sym FROM u WHERE y < 3)")
                    .noLeakCheck()
                    .returns("""
                            sym\tcount
                            b\t2
                            """);
            assertQuery("""
                    SELECT sym, count() c FROM t GROUP BY sym HAVING count() > 1
                    UNION ALL
                    SELECT sym, count() FROM u GROUP BY sym HAVING count() = 1
                    ORDER BY sym, c
                    """)
                    .noLeakCheck()
                    .returns("""
                            sym\tc
                            a\t1
                            a\t2
                            b\t2
                            c\t1
                            z\t1
                            """);
            assertQuery("SELECT sym, count() c FROM t GROUP BY sym HAVING count() > 1 EXCEPT SELECT sym, count() FROM u GROUP BY sym")
                    .noLeakCheck()
                    .returns("""
                            sym\tc
                            a\t2
                            """);
            assertQuery("SELECT sym, count() c FROM t GROUP BY sym HAVING count() > 1 INTERSECT SELECT sym, count() FROM u GROUP BY sym")
                    .noLeakCheck()
                    .returns("""
                            sym\tc
                            b\t2
                            """);
            assertQuery("DECLARE @min := 1 SELECT sym, count() FROM t GROUP BY sym HAVING count() > @min ORDER BY sym")
                    .noLeakCheck()
                    .returns("""
                            sym\tcount
                            a\t2
                            b\t2
                            """);
            // correlated scalar sub-queries in WHERE are supported; HAVING does not expose outer columns
            assertQuery("SELECT * FROM (SELECT sym, count() c FROM t GROUP BY sym) g WHERE c > (SELECT count() FROM u WHERE u.sym = g.sym) ORDER BY sym NULLS FIRST")
                    .noLeakCheck()
                    .returns("""
                            sym\tc
                            \t1
                            a\t2
                            """);
            assertQuery("SELECT sym, count() FROM t GROUP BY sym HAVING count() > (SELECT count() FROM u WHERE u.sym = t.sym)")
                    .noLeakCheck()
                    .fails(94, "Invalid table name or alias");
        });
    }

    @Test
    public void testHavingInSubQueryOfHaving() throws Exception {
        assertMemoryLeak(() -> {
            createHavingTable();
            assertQuery("SELECT sym, count() FROM t GROUP BY sym HAVING sym IN (SELECT sym FROM t GROUP BY sym HAVING count() > 1) ORDER BY sym")
                    .noLeakCheck()
                    .returns("""
                            sym\tcount
                            a\t2
                            b\t2
                            """);
            // each clause reads the aliases of its own select list, also after the sub-query of the outer clause
            assertQuery("SELECT sym, sum(x) + 0 s FROM t GROUP BY sym HAVING s > (SELECT count() * 1 AS c FROM t HAVING c > 1) AND s < 100")
                    .noLeakCheck()
                    .returns("""
                            sym\ts
                            b\t12
                            """);
            assertQuery("""
                    SELECT sym, sum(x) + 1 s FROM t GROUP BY sym HAVING s > (
                        SELECT max(x) - 1 AS m FROM t WHERE x < (SELECT count() + 1 AS c FROM t HAVING c > 1) HAVING m > 1
                    ) AND s < 100
                    """)
                    .noLeakCheck()
                    .returns("""
                            sym\ts
                            b\t13
                            """);
        });
    }

    @Test
    public void testHavingKeyExpressions() throws Exception {
        // HAVING repeats a GROUP BY expression over a column whose name an aggregate takes as its alias: the expression
        // reads the key, as in PostgreSQL. Odd x are 1, 3, 5 and 7, even x is 2.
        assertMemoryLeak(() -> {
            createHavingTable();
            final String odd = """
                    k\tx
                    1\t16
                    """;
            final String query = "SELECT x % 2 k, sum(x) x FROM t WHERE x IS NOT NULL GROUP BY x % 2 HAVING ";
            assertQuery(query + "x % 2 = 1")
                    .noLeakCheck()
                    .returns(odd);
            assertQuery(query + "t.X % 2 = 1")
                    .noLeakCheck()
                    .returns(odd);
            assertQuery(query + "(x % 2) * 10 + 1 = 11")
                    .noLeakCheck()
                    .returns(odd);
            assertQuery(query + "coalesce(x % 2, 0, 0) = 1")
                    .noLeakCheck()
                    .returns(odd);
            assertQuery(query + "x % 2 IN (1, 3, 5)")
                    .noLeakCheck()
                    .returns(odd);
            // outside the key expression, the name still reads the alias
            assertQuery(query + "x % 2 < 2 AND x > 10")
                    .noLeakCheck()
                    .returns(odd);
            assertQuery(query + "x % 3 = 1")
                    .noLeakCheck()
                    .returns(odd);
            assertQuery("SELECT x % 2 k, sum(x) x FROM t WHERE x IS NOT NULL HAVING x % 2 = 1")
                    .noLeakCheck()
                    .returns(odd);
            assertQuery("SELECT x % 2 k, sum(x) x FROM t WHERE x IS NOT NULL GROUP BY 1 HAVING x % 2 = 1")
                    .noLeakCheck()
                    .returns(odd);
            assertQuery("SELECT ts, x % 2 k, sum(x) x FROM t WHERE x IS NOT NULL SAMPLE BY 1d HAVING x % 2 = 1")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .returns("""
                            ts\tk\tx
                            2024-01-01T00:00:00.000000Z\t1\t6
                            2024-01-02T00:00:00.000000Z\t1\t10
                            """);
        });
    }

    @Test
    public void testHavingKeySpellings() throws Exception {
        // HAVING spells the key differently from GROUP BY, while an aggregate takes the name of its column as its alias.
        // Five rows have x other than 5, so a condition over the alias would keep other groups.
        assertMemoryLeak(() -> {
            createHavingTable();
            final String others = """
                    k\tx
                    true\t5
                    """;
            assertQuery("SELECT x <> 5 k, count() x FROM t GROUP BY x <> 5 HAVING x != 5")
                    .noLeakCheck()
                    .returns(others);
            assertQuery("SELECT x != 5 k, count() x FROM t GROUP BY x != 5 HAVING NOT (NOT (x <> 5))")
                    .noLeakCheck()
                    .returns(others);
            assertQuery("SELECT x < 1_000 k, count() x FROM t GROUP BY x < 1_000 HAVING NOT (x < 1000)")
                    .noLeakCheck()
                    .returns("""
                            k\tx
                            false\t1
                            """);
            assertQuery("SELECT x::LONG k, count() x FROM t GROUP BY x::LONG HAVING x::long = 7")
                    .noLeakCheck()
                    .returns("""
                            k\tx
                            7\t1
                            """);
            // quoted text is a value, so 'A' spells no key and the condition reads the alias
            assertQuery("SELECT sym = 'a' k, first(sym) sym FROM t WHERE sym = 'a' GROUP BY sym = 'a' HAVING sym = 'A'")
                    .noLeakCheck()
                    .returns("k\tsym\n");

            // the parser turns CASE WHEN x = 5 into a comparison of x
            final String five = """
                    k\tx
                    true\t1
                    """;
            final String isFive = "SELECT x = 5 k, count() x FROM t GROUP BY x = 5 HAVING ";
            assertQuery(isFive + "CASE WHEN x = 5 THEN count() = 1 ELSE count() > 100 END")
                    .noLeakCheck()
                    .returns(five);
            assertQuery(isFive + "CASE WHEN x = 5 THEN true END")
                    .noLeakCheck()
                    .returns(five);
            assertQuery(isFive + "coalesce(CASE WHEN 5 = x THEN true END, false)")
                    .noLeakCheck()
                    .returns(five);
            assertQuery("SELECT x = 5 k, count() x FROM t HAVING CASE WHEN x = 5 THEN count() = 1 ELSE count() > 100 END")
                    .noLeakCheck()
                    .returns(five);
            // a condition that spells no key reads the alias: the group of the other rows has x, their count, of 5
            assertQuery("SELECT x = 7 k, count() x FROM t GROUP BY x = 7 HAVING CASE WHEN x = 7 THEN false WHEN x = 5 THEN true ELSE false END")
                    .noLeakCheck()
                    .returns("""
                            k\tx
                            false\t5
                            """);
        });
    }

    @Test
    public void testHavingOrderLimitDistinct() throws Exception {
        assertMemoryLeak(() -> {
            createHavingTable();
            // HAVING drops the first group of the order, b, before LIMIT counts
            assertQuery("SELECT sym, count() FROM t WHERE x > 0 GROUP BY sym HAVING count() = 1 ORDER BY sum(x) DESC LIMIT 1")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sym\tcount
                            \t1
                            """);
            // and the last one, c
            assertQuery("SELECT sym, count() FROM t GROUP BY sym HAVING count() > 1 ORDER BY sym LIMIT -2")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sym\tcount
                            a\t2
                            b\t2
                            """);
            assertQuery("SELECT sym, count() c FROM t GROUP BY sym HAVING c > 1 ORDER BY c DESC, sym DESC")
                    .noLeakCheck()
                    .returns("""
                            sym\tc
                            b\t2
                            a\t2
                            """);
            assertQuery("SELECT DISTINCT count() c FROM t GROUP BY sym HAVING count() >= 1 ORDER BY c")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            c
                            1
                            2
                            """);
            assertQuery("SELECT DISTINCT sym, count() c FROM t GROUP BY sym HAVING count() > 1 ORDER BY count() DESC, sym")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sym\tc
                            a\t2
                            b\t2
                            """);
            assertQuery("SELECT DISTINCT sym, max(x) m FROM t GROUP BY sym HAVING count() = 1 ORDER BY sum(x)")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sym\tm
                            c\tnull
                            \t3
                            """);
            // an aggregate only HAVING reads is no column of the result
            final String distinct = "SELECT DISTINCT sym, max(x) m FROM t GROUP BY sym HAVING count() > 1";
            assertQuery(distinct + " ORDER BY sym")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sym\tm
                            a\t2
                            b\t7
                            """);
            assertQuery("SELECT * FROM (" + distinct + " UNION ALL SELECT 'z', 0) ORDER BY sym")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sym\tm
                            a\t2
                            b\t7
                            z\t0
                            """);
            execute("CREATE TABLE copied AS (" + distinct + ")");
            assertQuery("SELECT \"column\", type FROM table_columns('copied')")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            column\ttype
                            sym\tSYMBOL
                            m\tINT
                            """);
            assertQuery("SELECT DISTINCT sym FROM t GROUP BY sym, x HAVING count() = 1 AND x > 1 ORDER BY sym")
                    .noLeakCheck()
                    .expectSize()
                    .returns("sym\n\na\nb\n");
        });
    }

    @Test
    public void testHavingPlans() throws Exception {
        assertMemoryLeak(() -> {
            createHavingTable();
            // a conjunct that reads only grouping keys filters the rows before they group
            assertQuery("SELECT sym, count() FROM t GROUP BY sym HAVING sym = 'a' AND count() > 1")
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |* 0 | Filter         |       |       1 |
                            |  1 | └─Group By     |       |       1 |
                            |* 2 |   └─Table Scan | t     |       1 |
                            -----------------------------------------
                            
                              0 - filter: count > 1
                              1 - keys: [sym]
                                  values: [count()]
                              2 - filter: sym = 'a'
                            """)
                    .assertsPlan("""
                            Filter filter: 1<count
                                Async JIT Group By workers: 1
                                  keys: [sym]
                                  values: [count(*)]
                                  filter: sym='a'
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t
                            """);
            assertQuery("SELECT sym, count() FROM t GROUP BY sym HAVING sym = 'a' OR count() > 1")
                    .noLeakCheck()
                    .withBatchPlanContaining("Filter", "Group By", "Table Scan", "sym = 'a'", "count > 1")
                    .withBatchPlanNotContaining("|* 2 |   └─Table Scan")
                    .assertsPlan("""
                            Filter filter: (sym='a' or 1<count)
                                GroupBy vectorized: true workers: 1
                                  keys: [sym]
                                  values: [count(*)]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t
                            """);
            // so does a condition on a key under NOT
            assertQuery("SELECT sym, count() c FROM t GROUP BY sym HAVING NOT (sym = 'a' OR count() = 1)")
                    .noLeakCheck()
                    .withBatchPlanContaining("Filter", "Group By", "|* 2 |   └─Table Scan", "filter: c != 1", "filter: sym != 'a'")
                    .assertsPlan("""
                            Filter filter: c!=1
                                Async JIT Group By workers: 1
                                  keys: [sym]
                                  values: [count(*)]
                                  filter: sym!='a'
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t
                            """);
            // a key that a grouping set rolls up stays in the filter of the groups
            assertQuery("SELECT sym, x, count() FROM t GROUP BY ROLLUP(sym, x) HAVING sym = 'a'")
                    .noLeakCheck()
                    .withBatchPlanContaining("Filter", "Group By", "Table Scan", "filter: sym = 'a'")
                    .withBatchPlanNotContaining("|* 2 |   └─Table Scan")
                    .assertsPlan("""
                            Filter filter: sym='a'
                                Async Group By workers: 1
                                  keys: [sym,x]
                                  values: [count(*)]
                                  vectorized: false
                                  groupingSets: true
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t
                            """);
            // the sum of the products comes from the sum of the column, and the keys that derive from x from x
            assertQuery("SELECT x, x + 1, x + 2, sum(x * 10) s FROM t GROUP BY x, x + 1, x + 2 HAVING s > 10")
                    .noLeakCheck()
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Projection       |       |       1 |
                            |* 1 | └─Filter         |       |       1 |
                            |  2 |   └─Group By     |       |       1 |
                            |  3 |     └─Table Scan | t     |       1 |
                            -------------------------------------------
                            
                              0 - columns: [x, x + 1 AS column, x + 2 AS column1, sum * 10 AS s]
                              1 - filter: sum * 10 > 10
                              2 - keys: [x]
                                  values: [sum(x)]
                            """)
                    .assertsPlan("""
                            Filter filter: 10<s
                                VirtualRecord
                                  functions: [x,x+1,x+2,sum*10]
                                    GroupBy vectorized: true workers: 1
                                      keys: [x]
                                      values: [sum(x)]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t
                            """);
            // a value computed from a key filters the groups in legacy, and crosses the projection into the scan in batch
            assertQuery("SELECT sym, concat(sym, 'x') k, count() FROM t GROUP BY sym HAVING k = 'ax'")
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Projection     |       |       1 |
                            |  1 | └─Group By     |       |       1 |
                            |* 2 |   └─Table Scan | t     |       1 |
                            -----------------------------------------
                            
                              0 - columns: [sym, concat(sym, 'x') AS k, count]
                              1 - keys: [sym]
                                  values: [count()]
                              2 - filter: concat(sym, 'x') = 'ax'
                            """)
                    .assertsPlan("""
                            SelectedRecord
                                Filter filter: k='ax'
                                    VirtualRecord
                                      functions: [sym,count,concat([sym,'x'])]
                                        GroupBy vectorized: true workers: 1
                                          keys: [sym]
                                          values: [count(*)]
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t
                            """);
            assertQuery("SELECT count() FROM t HAVING count() > 100")
                    .noLeakCheck()
                    .withBatchPlanContaining("Filter", "filter: count > 100")
                    .assertsPlan("""
                            Filter filter: 100<count
                                Count
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t
                            """);
        });
    }

    @Test
    public void testHavingRejected() throws Exception {
        assertMemoryLeak(() -> {
            createHavingTable();
            assertQuery("SELECT sym FROM t HAVING sym = 'a'")
                    .noLeakCheck()
                    .fails(18, "HAVING requires GROUP BY, SAMPLE BY or an aggregate function");
            assertQuery("SELECT 1 FROM t HAVING true")
                    .noLeakCheck()
                    .fails(16, "HAVING requires GROUP BY, SAMPLE BY or an aggregate function");
            assertQuery("SELECT sym, count() FROM t GROUP BY sym HAVING x > 1")
                    .noLeakCheck()
                    .fails(47, "column must appear in GROUP BY clause or aggregate function");
            assertQuery("SELECT sym, count() FROM t HAVING x > 1")
                    .noLeakCheck()
                    .fails(34, "column must appear in GROUP BY clause or aggregate function");
            assertQuery("SELECT sym, count() FROM t GROUP BY sym HAVING abs(x) > 1")
                    .noLeakCheck()
                    .fails(51, "column must appear in GROUP BY clause or aggregate function");
            assertQuery("SELECT sym, count() FROM t GROUP BY sym HAVING x")
                    .noLeakCheck()
                    .fails(47, "column must appear in GROUP BY clause or aggregate function");
            assertQuery("SELECT count_distinct(x) FROM t HAVING sym = 'a'")
                    .noLeakCheck()
                    .fails(39, "column must appear in GROUP BY clause or aggregate function");
            assertQuery("SELECT sym, count() FROM t GROUP BY sym HAVING nope > 1")
                    .noLeakCheck()
                    .fails(47, "Invalid column: nope");
            assertQuery("SELECT sym, count() FROM t GROUP BY sym HAVING count()")
                    .noLeakCheck()
                    .fails(47, "boolean expression expected");
            assertQuery("SELECT sym, count() FROM t GROUP BY sym HAVING sym")
                    .noLeakCheck()
                    .fails(47, "boolean expression expected");
            assertQuery("SELECT sym, count() FROM t GROUP BY sym HAVING 'abc'")
                    .noLeakCheck()
                    .fails(47, "boolean expression expected");
            // an alias fails where HAVING names it, not where the select list defines it
            assertQuery("SELECT sym, count() c FROM t GROUP BY sym HAVING c")
                    .noLeakCheck()
                    .fails(49, "boolean expression expected");
            assertQuery("SELECT sym, count() c FROM t GROUP BY sym HAVING NOT c")
                    .noLeakCheck()
                    .fails(53, "argument type mismatch for function `not` at #1 expected: BOOLEAN, actual: LONG");
            assertQuery("SELECT sym, count() c FROM t GROUP BY sym HAVING c AND true")
                    .noLeakCheck()
                    .fails(49, "expression type mismatch, expected: BOOLEAN, actual: LONG");
            assertQuery("SELECT sym s, count() FROM t GROUP BY sym HAVING s")
                    .noLeakCheck()
                    .fails(49, "boolean expression expected");
            assertQuery("SELECT 5 one, count() FROM t HAVING one")
                    .noLeakCheck()
                    .fails(36, "boolean expression expected");
            assertQuery("SELECT 5 one, count() FROM t HAVING one AND true")
                    .noLeakCheck()
                    .fails(36, "expression type mismatch, expected: BOOLEAN, actual: INT");
            assertQuery("SELECT sym, count() FROM t GROUP BY sym HAVING sum(count()) > 1")
                    .noLeakCheck()
                    .fails(51, "Aggregate function cannot be passed as an argument");
            assertQuery("SELECT sym, count() FROM t GROUP BY sym HAVING row_number() OVER () > 1")
                    .noLeakCheck()
                    .fails(47, "window function is not allowed in HAVING clause");
            assertQuery("SELECT sym, count(), row_number() OVER (ORDER BY sym) FROM t GROUP BY sym HAVING count() > 1")
                    .noLeakCheck()
                    .fails(21, "Window function is not allowed in context of aggregation. Use sub-query.");
        });
    }

    @Test
    public void testHavingScalarOverloadOfAggregateName() throws Exception {
        // array_elem_sum() of two arrays is a scalar function that shares its name with an aggregate
        assertMemoryLeak(() -> {
            execute("CREATE TABLE arrays (x LONG, a DOUBLE[], b DOUBLE[])");
            execute("INSERT INTO arrays VALUES (1, ARRAY[1.0, 2.0], ARRAY[10.0, 20.0]), (1, ARRAY[3.0], ARRAY[30.0]), (2, ARRAY[5.0], ARRAY[50.0])");
            assertQuery("SELECT x, count() c FROM arrays GROUP BY x HAVING array_elem_sum(ARRAY[1.0], ARRAY[2.0])[1] = 3 ORDER BY x")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\tc
                            1\t2
                            2\t1
                            """);
            assertQuery("SELECT x, count() c FROM arrays GROUP BY x HAVING array_elem_sum(ARRAY[1.0], ARRAY[2.0])[1] = 4")
                    .noLeakCheck()
                    .expectSize()
                    .returns("x\tc\n");
            assertQuery("SELECT x, count() c FROM arrays GROUP BY x HAVING array_elem_sum(a, b)[1] > 0")
                    .noLeakCheck()
                    .fails(68, "column must appear in GROUP BY clause or aggregate function");

            // without GROUP BY, the selected call keys the groups and the call HAVING reads adds no key
            assertQuery("SELECT x, array_elem_sum(a, b) s, count() c FROM arrays HAVING array_elem_sum(a, b)[1] > 20 ORDER BY x")
                    .noLeakCheck()
                    .returns("""
                            x\ts\tc
                            1\t[33.0]\t1
                            2\t[55.0]\t1
                            """);
            assertQuery("SELECT x, array_elem_sum(a, b) s, count() c FROM arrays HAVING array_elem_sum(ARRAY[1.0], ARRAY[x::DOUBLE])[1] > 2")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\ts\tc
                            2\t[55.0]\t1
                            """);
            assertQuery("SELECT x, array_elem_sum(a, b) s, count() c FROM arrays HAVING array_elem_sum(a, a)[1] > 0")
                    .noLeakCheck()
                    .fails(81, "column must appear in GROUP BY clause or aggregate function");
        });
    }

    @Test
    public void testHavingWithoutGroupBy() throws Exception {
        assertMemoryLeak(() -> {
            createHavingTable();
            assertQuery("SELECT sym FROM t HAVING count() > 1 ORDER BY sym")
                    .noLeakCheck()
                    .returns("""
                            sym
                            a
                            b
                            """);
            assertQuery("SELECT sym, x FROM t HAVING count() = 1 AND x > 4 ORDER BY sym, x")
                    .noLeakCheck()
                    .returns("""
                            sym\tx
                            b\t5
                            b\t7
                            """);
            assertQuery("SELECT count() FROM t HAVING count() > 1")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            count
                            6
                            """);
            assertQuery("SELECT count(*) FROM t HAVING count(*) > 100")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            count
                            """);
            assertQuery("SELECT count() FROM t WHERE x > 100 HAVING count() = 0")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            count
                            0
                            """);
            assertQuery("SELECT sum(x) FROM t WHERE x > 100 HAVING sum(x) IS NULL")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            sum
                            null
                            """);
            assertQuery("SELECT max(x) FROM t HAVING min(x) > 1")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            max
                            """);
            assertQuery("SELECT count_distinct(x) FROM t HAVING count_distinct(x) > 1")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            count_distinct
                            5
                            """);
            assertQuery("SELECT count_distinct(x) FROM t HAVING count() > 6")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            count_distinct
                            """);

            // the shorthand sub-query keeps its HAVING clause rather than collapsing into the table
            execute("CREATE TABLE d (k SYMBOL)");
            execute("INSERT INTO d VALUES ('a'), ('a'), ('b')");
            assertQuery("SELECT * FROM (d HAVING count() > 1)")
                    .noLeakCheck()
                    .returns("""
                            k
                            a
                            """);
            assertQuery("SELECT * FROM (d)")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k
                            a
                            a
                            b
                            """);
        });
    }

    @Test
    public void testImplicitGroupByFoldedColumnReadMixedWithAggregates() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k INT, j INT)");
            execute("INSERT INTO t VALUES (1, 1), (1, 2), (2, 3), (2, 4), (NULL, 5), (3, 6)");
            // length(typeOf(k)) folds to 3 but reads k outside an aggregate, so k keys the groups, as GROUP BY k would:
            // no group over no rows, and groups of 2, 2, 1 and 1 rows over the table
            for (String input : new String[]{"t WHERE k = 100", "t WHERE false"}) {
                assertQuery("SELECT count() n FROM " + input + " ORDER BY count() + length(typeOf(k))")
                        .returns("n\n");
                assertQuery("SELECT count() + length(typeOf(k)) n FROM " + input)
                        .returns("n\n");
                assertQuery("SELECT n FROM (SELECT count() n, count() + length(typeOf(k)) m FROM " + input + ") WHERE m > 4")
                        .returns("n\n");
            }
            assertQuery("SELECT count() n FROM t ORDER BY count() + length(typeOf(k))")
                    .expectSize()
                    .returns("""
                            n
                            1
                            1
                            2
                            2
                            """);
            assertQuery("SELECT count() + length(typeOf(k)) n FROM t ORDER BY n")
                    .expectSize()
                    .returns("""
                            n
                            4
                            4
                            5
                            5
                            """);
            assertQuery("SELECT n FROM (SELECT count() n, count() + length(typeOf(k)) m FROM t) WHERE m > 4 ORDER BY n")
                    .returns("""
                            n
                            2
                            2
                            """);
            // a part that reads no column stays a constant: one row over no rows
            assertQuery("SELECT coalesce(NULL::INT, 99) + count() n FROM t WHERE k = 100")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            n
                            99
                            """);
        });
    }

    @Test
    public void testImplicitGroupByKeyFoldedFromColumnStaysKey() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE empty_t (c1 INT, k SYMBOL)");
            execute("CREATE TABLE t (c1 INT, k SYMBOL)");
            execute("INSERT INTO t VALUES (1, 'a'), (2, NULL), (3, 'a')");
            assertQuery("SELECT ((c1 * (CASE WHEN k IS NULL THEN NULL END)))::VARCHAR AS e0, count() AS a0 FROM empty_t WHERE false")
                    .returns("e0\ta0\n");
            assertQuery("SELECT c1 * NULL x, count() FROM empty_t")
                    .returns("x\tcount\n");
            assertQuery("SELECT coalesce(c1 * NULL, 5) x, count() FROM empty_t")
                    .returns("x\tcount\n");
            assertQuery("SELECT c1 * NULL x, count() FROM t WHERE c1 > 100")
                    .returns("x\tcount\n");
            assertQuery("SELECT c1 * NULL x, count() FROM t")
                    .expectSize()
                    .returns("""
                            x\tcount
                            null\t3
                            """);
            assertQuery("SELECT k, c1 * NULL x, count() FROM t ORDER BY k")
                    .expectSize()
                    .returns("""
                            k\tx\tcount
                            \tnull\t1
                            a\tnull\t2
                            """);
            assertQuery("SELECT 1 x, count() FROM empty_t")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            x\tcount
                            1\t0
                            """);
            assertQuery("SELECT CASE extract(year FROM '2024-01-09'::TIMESTAMP) WHEN -2 THEN 'a' END x, count() FROM empty_t")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            x\tcount
                            \t0
                            """);
        });
    }

    @Test
    public void testImplicitSymbolKeyOverJoinAndUnion() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE gt (s SYMBOL, k INT)");
            execute("CREATE TABLE gu (s SYMBOL, k INT)");
            execute("INSERT INTO gt VALUES ('a', 1), ('b', 2), ('a', 3)");
            execute("INSERT INTO gu VALUES ('b', 1), ('c', 2), ('b', 3), ('c', 4)");
            final String joined = "SELECT t.s, count() c FROM gt t JOIN gu u ON t.k = u.k";
            final String united = "SELECT s, count() c FROM (SELECT s FROM gt UNION ALL SELECT s FROM gu)";
            assertQuery(joined + " ORDER BY s")
                    .expectSize()
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Sort               |       |       1 |
                            |  1 | └─Group By         |       |       1 |
                            |* 2 |   └─Hash Join      |       |       1 |
                            |  3 |     ├─Table Scan   | gu    |       1 |
                            |  4 |     └─Hash Build   |       |       1 |
                            |  5 |       └─Table Scan | gt    |       1 |
                            ---------------------------------------------
                            
                              0 - keys: [s]
                              1 - keys: [t.s]
                                  values: [count() AS c]
                              2 - condition: t.k = u.k
                            """)
                    .withPlan("""
                            Encode sort light
                              keys: [s]
                                Async Hash Join Group By workers: 1
                                  logicalJoinType: inner
                                  physicalJoinType: inner
                                  inputSwapped: true
                                  condition: u.k=t.k
                                  buildStrategy: shared
                                  buildPayload: copied when the probe is large enough
                                  keys: [s]
                                  values: [count(*)]
                                    Probe
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: gu
                                    Build
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: gt
                            """)
                    .returns("""
                            s\tc
                            a\t2
                            b\t1
                            """);
            assertQuery(united + " ORDER BY s")
                    .expectSize()
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Sort               |       |       1 |
                            |  1 | └─Group By         |       |       1 |
                            |  2 |   └─Union All      |       |       1 |
                            |  3 |     ├─Projection   |       |       1 |
                            |  4 |     │ └─Table Scan | gt    |       1 |
                            |  5 |     └─Projection   |       |       1 |
                            |  6 |       └─Table Scan | gu    |       1 |
                            ---------------------------------------------
                            
                              0 - keys: [s]
                              1 - keys: [s]
                                  values: [count() AS c]
                              3 - columns: [s::SYMBOL]
                              5 - columns: [s::SYMBOL]
                            """)
                    .withPlan("""
                            Encode sort light
                              keys: [s]
                                GroupBy vectorized: false
                                  keys: [s]
                                  values: [count(*)]
                                    UnionSymbolCast
                                      functions: [s::symbol]
                                        Union All
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: gt
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: gu
                            """)
                    .returns("""
                            s\tc
                            a\t2
                            b\t3
                            c\t2
                            """);
            assertQuery("SELECT g.s, g.c, x.k FROM (" + joined + ") g JOIN gu x ON g.s = x.s ORDER BY x.k")
                    .returns("""
                            s\tc\tk
                            b\t1\t1
                            b\t1\t3
                            """);
            assertQuery("SELECT g.s, g.c, x.k FROM (" + united + ") g JOIN gu x ON g.s = x.s ORDER BY x.k")
                    .returns("""
                            s\tc\tk
                            b\t3\t1
                            c\t2\t2
                            b\t3\t3
                            c\t2\t4
                            """);
            assertQuery("SELECT * FROM (" + joined + ") WHERE s = 'b'")
                    .expectSize()
                    .returns("""
                            s\tc
                            b\t1
                            """);
            assertQuery("SELECT * FROM (" + united + ") WHERE s = 'c'")
                    .expectSize()
                    .returns("""
                            s\tc
                            c\t2
                            """);
        });
    }

    @Test
    public void testKeyOfArrayOrIntervalTypeGroups() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, x LONG, d DOUBLE[]) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('2024-01-01T00:10', 1, ARRAY[1.0]), ('2024-01-01T01:10', 2, ARRAY[1.0]), ('2024-01-01T01:20', 3, ARRAY[2.0])");
            assertQuery("SELECT d, count() n FROM t ORDER BY n")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            d\tn
                            [2.0]\t1
                            [1.0]\t2
                            """);
            assertQuery("SELECT DISTINCT d, d[1] e FROM t ORDER BY e")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            d\te
                            [1.0]\t1.0
                            [2.0]\t2.0
                            """);
            assertQuery("SELECT count() n FROM (SELECT DISTINCT d, count() c FROM t GROUP BY d)")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("""
                            n
                            2
                            """);
            assertQuery("SELECT count() n FROM (SELECT DISTINCT d, row_number() OVER (PARTITION BY d) rn FROM t)")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("""
                            n
                            3
                            """);
            assertQuery("SELECT x, row_number() OVER (PARTITION BY d) rn FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("""
                            x\trn
                            1\t1
                            2\t2
                            3\t1
                            """);
            assertQuery("SELECT a.x, b.x bx FROM t a JOIN t b ON a.d = b.d ORDER BY a.x, b.x")
                    .noLeakCheck()
                    .returns("""
                            x\tbx
                            1\t1
                            1\t2
                            2\t1
                            2\t2
                            3\t3
                            """);
            assertQuery("SELECT count() n FROM (SELECT d FROM t UNION SELECT d FROM t)")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("""
                            n
                            2
                            """);
            assertQuery("SELECT count() n FROM (SELECT DISTINCT d FROM t UNION SELECT d FROM t)")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("""
                            n
                            2
                            """);
            assertQuery("SELECT count() n FROM (SHOW COLUMNS FROM t UNION SHOW COLUMNS FROM t)")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("""
                            n
                            3
                            """);
            assertQuery("SELECT count() n FROM (SELECT current_schemas(true) c FROM t UNION ALL SELECT current_schemas(true) c FROM t)")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("""
                            n
                            6
                            """);
            assertQuery("SELECT count() n FROM (SELECT DISTINCT interval(ts, ts) iv FROM t)")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("""
                            n
                            3
                            """);
            assertQuery("SELECT array_elem_sum(d, d) k, count() n FROM t ORDER BY n")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tn
                            [4.0]\t1
                            [2.0]\t2
                            """);
            assertQuery("SELECT current_schemas(true) c, count() n FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("""
                            c\tn
                            {public}\t3
                            """);
        });
    }

    @Test
    public void testKeyOfUnsupportedTypeRejectedAfterBindingErrors() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY");
            final String texts = "(SELECT ts, x, current_schemas(true) c FROM t)";
            final String[] queries = {
                    "SELECT x, row_number() OVER (PARTITION BY nosuchfn(x)) rn FROM t",
                    "SELECT x, row_number() OVER (PARTITION BY current_schemas(true), nosuchfn(x)) rn FROM t",
                    "SELECT x, row_number() OVER (PARTITION BY current_schemas(true)) rn, nosuchfn(x) y FROM t",
                    "SELECT nosuchfn(x) k, count() n FROM t GROUP BY k",
                    "SELECT current_schemas(true) c, count() n FROM t GROUP BY c, nosuchfn(x)",
                    "SELECT ts, c, nosuchfn(x) y, count() n FROM " + texts + " SAMPLE BY 1h",
                    "SELECT DISTINCT nosuchfn(x) FROM t",
                    "SELECT DISTINCT current_schemas(true) c, nosuchfn(x) FROM t",
                    "SELECT a.x FROM t a JOIN t b ON nosuchfn(a.x) = b.x",
                    "SELECT a.x FROM " + texts + " a JOIN " + texts + " b ON a.c = b.c AND nosuchfn(a.x) > 0",
                    "SELECT a.x FROM " + texts + " a JOIN " + texts + " b ON a.c = b.c WHERE nosuchfn(a.x) > 0",
                    "SELECT current_schemas(true) c FROM t UNION SELECT nosuchfn(x) FROM t",
                    "SELECT nosuchfn(x) FROM (SELECT x, current_schemas(true) c FROM t EXCEPT SELECT x, current_schemas(true) c FROM t)",
            };
            for (String sql : queries) {
                assertException(sql, sql.indexOf("nosuchfn"), "unknown function name: nosuchfn(LONG)");
            }
        });
    }

    @Test
    public void testKeyOfUnsupportedTypeRejected() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('2024-01-01T00:10', 1), ('2024-01-01T01:10', 2)");
            final String texts = "(SELECT ts, x, current_schemas(true) c FROM t)";
            final String records = "(SELECT x, pg_catalog.pg_class() r FROM t)";
            final String[][] cases = {
                    {"SELECT ts, current_schemas(true) c, count() n FROM t GROUP BY ts, c", "current_schemas", "key type is not supported: text[]"},
                    {"SELECT current_schemas(true) c, count() n FROM t GROUP BY c", "current_schemas", "key type is not supported: text[]"},
                    {"SELECT x, c, count() n FROM " + texts + " GROUP BY ROLLUP(x, c)", "c,", "key type is not supported: text[]"},
                    {"SELECT c, count() n FROM " + texts, "c,", "key type is not supported: text[]"},
                    {"SELECT ts, current_schemas(true) c, count() n FROM t SAMPLE BY 1h", "current_schemas", "key type is not supported: text[]"},
                    {"SELECT ts, c, count() n FROM " + texts + " SAMPLE BY 1h", "c,", "key type is not supported: text[]"},
                    {"SELECT ts, c, count() n FROM " + texts + " SAMPLE BY 1h FILL(NULL)", "c,", "key type is not supported: text[]"},
                    {"SELECT DISTINCT current_schemas(true) c FROM t", "current_schemas", "key type is not supported: text[]"},
                    {"SELECT DISTINCT current_schemas(true) c, count() n FROM t", "current_schemas", "key type is not supported: text[]"},
                    {"SELECT DISTINCT * FROM " + texts, "*", "key type is not supported: text[]"},
                    {"SELECT DISTINCT x, current_schemas(true) c, count() n FROM t GROUP BY x", "current_schemas", "key type is not supported: text[]"},
                    {"SELECT DISTINCT current_schemas(true) c, row_number() OVER () rn FROM t", "current_schemas", "key type is not supported: text[]"},
                    {"SELECT x, row_number() OVER (PARTITION BY current_schemas(true)) rn FROM t", "current_schemas", "key type is not supported: text[]"},
                    {"SELECT x, row_number() OVER (PARTITION BY c) rn FROM " + texts, "c)", "key type is not supported: text[]"},
                    {"SELECT a.x, b.x FROM " + texts + " a JOIN " + texts + " b ON a.c = b.c", "b.c", "key type is not supported: text[]"},
                    {"SELECT a.x, b.x FROM " + texts + " a LEFT JOIN " + texts + " b ON a.c = b.c", "b.c", "key type is not supported: text[]"},
                    {"SELECT a.x, b.x FROM " + texts + " a ASOF JOIN " + texts + " b ON (c)", "c)", "key type is not supported: text[]"},
                    {"SELECT a.x FROM t a JOIN " + texts + " b ON a.x = b.c", "b.c", "join column type mismatch"},
                    {"SELECT current_schemas(true) c FROM t UNION SELECT current_schemas(true) c FROM t", "current_schemas", "key type is not supported: text[]"},
                    {"SELECT current_schemas(true) c FROM t EXCEPT SELECT current_schemas(false) c FROM t", "current_schemas", "key type is not supported: text[]"},
                    {"SELECT current_schemas(true) c FROM t INTERSECT SELECT current_schemas(true) c FROM t", "current_schemas", "key type is not supported: text[]"},
                    {"(SELECT current_schemas(true) c FROM t LIMIT 1) UNION SELECT current_schemas(true) c FROM t", "(", "key type is not supported: text[]"},
                    {"SELECT r, count() n FROM " + records, "r,", "key type is not supported: RECORD"},
                    {"SELECT DISTINCT r FROM " + records, "r FROM", "key type is not supported: RECORD"},
                    {"SELECT x, row_number() OVER (PARTITION BY r) rn FROM " + records, "r)", "key type is not supported: RECORD"},
                    {"SELECT * FROM t PIVOT (count() FOR x IN (SELECT DISTINCT current_schemas(true) c FROM t))", "current_schemas", "key type is not supported: text[]"},
                    {"SELECT * FROM " + texts + " PIVOT (count() FOR x IN (1, 2) GROUP BY c)", "c)", "key type is not supported: text[]"},
                    {"SELECT * FROM " + texts + " PIVOT (count() FOR x IN (1, 2) GROUP BY ts, c)", "c)", "key type is not supported: text[]"},
                    {"SELECT * FROM t PIVOT (count() FOR x IN (1, 2) GROUP BY current_schemas(true))", "current_schemas(true))", "key type is not supported: text[]"},
                    {"SELECT * FROM " + records + " PIVOT (count() FOR x IN (1, 2) GROUP BY r)", "r)", "key type is not supported: RECORD"},
            };
            for (String[] c : cases) {
                assertException(c[0], c[0].indexOf(c[1]), c[2]);
            }
            assertQuery("SELECT * FROM (SELECT x FROM t) PIVOT (count() FOR x IN (SELECT DISTINCT x FROM t ORDER BY x))")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            1\t2
                            1\t1
                            """);
            assertQuery("SELECT ts, x, count() n FROM t SAMPLE BY 1h")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .returns("""
                            ts\tx\tn
                            2024-01-01T00:00:00.000000Z\t1\t1
                            2024-01-01T01:00:00.000000Z\t2\t1
                            """);
        });
    }

    @Test
    public void testLatestByImplicitGroupBy1() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, rnd.nextInt(4));

        assertMemoryLeak(() -> {
            execute("create table t (s1 symbol, s2 symbol, l long, ts timestamp) timestamp(ts) partition by day;");
            execute(
                    "insert into t values " +
                            "('a', 'c', 11, '2021-11-17T17:35:01.000000Z')," +
                            "('a', 'd', 12, '2021-11-17T17:35:02.000000Z')," +
                            "('b', 'd', 13, '2021-11-17T17:35:01.000000Z')," +
                            "('b', 'c', 14, '2021-11-17T17:35:02.000000Z');"
            );
            String query = "select s2, sum(l) from t where s2 in ('c') latest on ts partition by s1";
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Group By       |       |       1 |
                            |  1 | └─Latest By    |       |       1 |
                            |* 2 |   └─Table Scan | t     |       1 |
                            -----------------------------------------
                            
                              0 - keys: [s2]
                                  values: [sum(l)]
                              1 - keys: [s1]
                                  timestamp: ts
                              2 - filter: s2 IN ('c')
                                  order: ts desc
                            """)
                    .assertsPlan("""
                            GroupBy vectorized: false
                              keys: [s2]
                              values: [sum(l)]
                                LatestByDeferredListValuesFiltered
                                  jit: true
                                  filter: s2 in [c]
                                    Frame backward scan on: t
                            """);
            assertQuery(query)
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            s2\tsum
                            c\t25
                            """);
        });
    }

    @Test
    public void testLatestByImplicitGroupBy2() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, rnd.nextInt(4));

        assertMemoryLeak(() -> {
            execute("create table t (s1 symbol index, s2 symbol index, l long, ts timestamp) timestamp(ts) partition by day;");
            execute(
                    "insert into t values " +
                            "('a', 'c', 11, '2021-11-17T17:35:01.000000Z')," +
                            "('a', 'd', 12, '2021-11-17T17:35:02.000000Z')," +
                            "('b', 'd', 13, '2021-11-17T17:35:01.000000Z')," +
                            "('b', 'c', 14, '2021-11-17T17:35:02.000000Z');"
            );
            String query = "select s2, sum(l) from t where s2 in ('c', 'd') latest on ts partition by s1 order by s2";
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Sort             |       |       1 |
                            |  1 | └─Group By       |       |       1 |
                            |  2 |   └─Latest By    |       |       1 |
                            |* 3 |     └─Table Scan | t     |       1 |
                            -------------------------------------------
                            
                              0 - keys: [s2]
                              1 - keys: [s2]
                                  values: [sum(l)]
                              2 - keys: [s1]
                                  timestamp: ts
                              3 - filter: s2 IN ('c', 'd')
                                  order: ts desc
                            """)
                    .assertsPlan("""
                            Encode sort light
                              keys: [s2]
                                GroupBy vectorized: false
                                  keys: [s2]
                                  values: [sum(l)]
                                    LatestByDeferredListValuesFiltered
                                      jit: true
                                      filter: s2 in [c,d]
                                        Frame backward scan on: t
                            """);
            assertQuery(query)
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            s2\tsum
                            c\t14
                            d\t12
                            """);
        });
    }

    @Test
    public void testLatestByImplicitGroupBy3() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, rnd.nextInt(4));

        assertMemoryLeak(() -> {
            execute("create table t (s1 symbol index, s2 symbol index, l long, ts timestamp) timestamp(ts) partition by day;");
            execute(
                    "insert into t values " +
                            "('a', 'c', 11, '2021-11-17T17:35:01.000000Z')," +
                            "('a', 'd', 12, '2021-11-17T17:35:02.000000Z')," +
                            "('b', 'd', 13, '2021-11-17T17:35:01.000000Z')," +
                            "('b', 'c', 14, '2021-11-17T17:35:02.000000Z');"
            );
            String query = "select concat('_', s2, '_'), sum(l) from t where s2 in ('d') latest on ts partition by s1";
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Group By       |       |       1 |
                            |  1 | └─Latest By    |       |       1 |
                            |* 2 |   └─Table Scan | t     |       1 |
                            -----------------------------------------
                            
                              0 - keys: [concat('_', s2, '_')]
                                  values: [sum(l)]
                              1 - keys: [s1]
                                  timestamp: ts
                              2 - filter: s2 IN ('d')
                                  order: ts desc
                            """)
                    .assertsPlan("""
                            GroupBy vectorized: false
                              keys: [concat]
                              values: [sum(l)]
                                LatestByDeferredListValuesFiltered
                                  jit: true
                                  filter: s2 in [d]
                                    Frame backward scan on: t
                            """);
            assertQuery(query)
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            concat\tsum
                            _d_\t25
                            """);
        });
    }

    @Test
    public void testLiftAliasesFromInnerSelect1() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, rnd.nextInt(4));

        assertMemoryLeak(() -> {
            execute("create table x ( a int, b int, c symbol, ts timestamp ) timestamp(ts) partition by DAY WAL;");
            execute("insert into x values (1,2,'3', now()), (2,3, '3', now()), (5,6,'4', now())");
            drainWalQueue();
            String query =
                    """
                            select a, b, c as z, count(*) as views
                            from x
                            where a = 1
                            group by a,b,z
                            """;
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Group By     |       |       1 |
                            |* 1 | └─Table Scan | x     |       1 |
                            ---------------------------------------
                            
                              0 - keys: [a, b, c AS z]
                                  values: [count() AS views]
                              1 - filter: a = 1
                            """)
                    .assertsPlan("""
                            Async JIT Group By workers: 1
                              keys: [a,b,z]
                              values: [count(*)]
                              filter: a=1
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: x
                            """);
            assertQuery(query)
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            a\tb\tz\tviews
                            1\t2\t3\t1
                            """);
        });
    }

    @Test
    public void testLiftAliasesFromInnerSelect10() throws Exception {
        // test that it properly handles max(ts) ts on lhs and data.ts ts on rhs
        assertMemoryLeak(() -> {
            execute("create table tab (ts timestamp, i long, j long) timestamp(ts)");
            execute("insert into tab " +
                    "select (100000+x)::timestamp, " +
                    "rnd_long(1,20,10), " +
                    "rnd_long(1,1000,5) " +
                    "from long_sequence(1000000)");

            String query1 = "select max(ts) as ts, i, avg(j) as avg, sum(j::double) as sum, first(j::double) as first_value " +
                    "from (" +
                    "  select data.ts, data.i, data.j " +
                    "  from (select i, max(ts) as max from tab group by i) cnt " +
                    "  join tab data on cnt.i = data.i and data.ts >= (cnt.max - 80000) " +
                    "  order by data.i, ts" +
                    ")" +
                    "group by i " +
                    "order by i ";

            // cross-check with re-write using aggregate functions; the join sorted by i yields the same rows on every
            // evaluation, so the GROUP BY streams them in the order of i
            assertQuery(query1)
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            ts\ti\tavg\tsum\tfirst_value
                            1970-01-01T00:00:01.099967Z\tnull\t495.40261282660333\t1668516.0\t481.0
                            1970-01-01T00:00:01.099995Z\t1\t495.08707124010556\t1688742.0\tnull
                            1970-01-01T00:00:01.099973Z\t2\t506.5011448196909\t1769715.0\t697.0
                            1970-01-01T00:00:01.099908Z\t3\t505.95267958950967\t1774882.0\t16.0
                            1970-01-01T00:00:01.099977Z\t4\t501.16155593412833\t1765091.0\t994.0
                            1970-01-01T00:00:01.099994Z\t5\t494.87667161961366\t1665260.0\t701.0
                            1970-01-01T00:00:01.099991Z\t6\t500.67453098351336\t1761373.0\t830.0
                            1970-01-01T00:00:01.099998Z\t7\t497.7231450719823\t1797776.0\t293.0
                            1970-01-01T00:00:01.099997Z\t8\t498.6340425531915\t1757685.0\t868.0
                            1970-01-01T00:00:01.099992Z\t9\t499.1758750361585\t1725651.0\t528.0
                            1970-01-01T00:00:01.099989Z\t10\t500.3242937853107\t1771148.0\t936.0
                            1970-01-01T00:00:01.099976Z\t11\t501.4019192774485\t1776467.0\t720.0
                            1970-01-01T00:00:01.099984Z\t12\t489.8953058321479\t1721982.0\t949.0
                            1970-01-01T00:00:01.099952Z\t13\t500.65723270440253\t1751299.0\t518.0
                            1970-01-01T00:00:01.099996Z\t14\t506.8769141866513\t1754301.0\tnull
                            1970-01-01T00:00:01.100000Z\t15\t497.0794058840331\t1740275.0\t824.0
                            1970-01-01T00:00:01.099979Z\t16\t499.3338209479228\t1706723.0\t38.0
                            1970-01-01T00:00:01.099951Z\t17\t492.7804469273743\t1764154.0\t698.0
                            1970-01-01T00:00:01.099999Z\t18\t501.4806333050608\t1773737.0\t204.0
                            1970-01-01T00:00:01.099957Z\t19\t501.01901034386356\t1792145.0\t712.0
                            1970-01-01T00:00:01.099987Z\t20\t498.1350566366541\t1715079.0\t188.0
                            """);

            assertQuery(query1)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------------------
                            | Id | Operation                  | Table | Workers |
                            -----------------------------------------------------
                            |  0 | Projection                 |       |       1 |
                            |  1 | └─Stream Group By          |       |       1 |
                            |  2 |   └─Sort                   |       |       1 |
                            |  3 |     └─Projection           |       |       1 |
                            |* 4 |       └─Filter             |       |       1 |
                            |* 5 |         └─Hash Join        |       |       1 |
                            |  6 |           ├─Table Scan     | tab   |       1 |
                            |  7 |           └─Hash Build     |       |       1 |
                            |  8 |             └─Group By     |       |       1 |
                            |  9 |               └─Table Scan | tab   |       1 |
                            -----------------------------------------------------
                            
                              0 - columns: [ts, i, avg, sum, first_value]
                              1 - keys: [i]
                                  values: [max(ts) AS ts, avg(j), sum(j::DOUBLE), first(j::DOUBLE) AS first_value]
                              2 - keys: [i, ts]
                              3 - columns: [data.ts, data.i, data.j]
                              4 - filter: data.ts >= cnt.max - 80000
                              5 - condition: cnt.i = data.i
                              8 - keys: [i]
                                  values: [max(ts)]
                            """)
                    .assertsPlan("""
                            SelectedRecord
                                Stream Group By
                                  keys: [i]
                                  values: [max(ts),avg(j),sum(j::double),first(j::double)]
                                    Encode sort
                                      keys: [i, ts]
                                        SelectedRecord
                                            Filter filter: data.ts>=cnt.max-80000
                                                Hash Join Light
                                                  condition: data.i=cnt.i
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: tab
                                                    Hash
                                                        Async Group By workers: 1
                                                          keys: [i]
                                                          values: [max(ts)]
                                                          filter: null
                                                            PageFrame
                                                                Row forward scan
                                                                Frame forward scan on: tab
                            """);

            String query2 = "select last(ts) as ts, " +
                    "i, " +
                    "last(avg) as avg, " +
                    "last(sum) as sum, " +
                    "last(first_value) as first_value " +
                    "from (  " +
                    "  select * from (" +
                    "    select ts, i, " +
                    "    avg(j) over (partition by i order by ts range between 80000 preceding and current row) avg, " +
                    "    sum(j) over (partition by i order by ts range between 80000 preceding and current row) sum, " +
                    "    first_value(j) over (partition by i order by ts range between 80000 preceding and current row) first_value, " +
                    "    from tab ) " +
                    "  limit -100 )" +
                    "order by i";

            assertQuery(query2)
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            ts\ti\tavg\tsum\tfirst_value
                            1970-01-01T00:00:01.099967Z\tnull\t495.40261282660333\t1668516.0\t481
                            1970-01-01T00:00:01.099995Z\t1\t495.08707124010556\t1688742.0\tnull
                            1970-01-01T00:00:01.099973Z\t2\t506.5011448196909\t1769715.0\t697
                            1970-01-01T00:00:01.099908Z\t3\t505.95267958950967\t1774882.0\t16
                            1970-01-01T00:00:01.099977Z\t4\t501.16155593412833\t1765091.0\t994
                            1970-01-01T00:00:01.099994Z\t5\t494.87667161961366\t1665260.0\t701
                            1970-01-01T00:00:01.099991Z\t6\t500.67453098351336\t1761373.0\t830
                            1970-01-01T00:00:01.099998Z\t7\t497.7231450719823\t1797776.0\t293
                            1970-01-01T00:00:01.099997Z\t8\t498.6340425531915\t1757685.0\t868
                            1970-01-01T00:00:01.099992Z\t9\t499.1758750361585\t1725651.0\t528
                            1970-01-01T00:00:01.099989Z\t10\t500.3242937853107\t1771148.0\t936
                            1970-01-01T00:00:01.099976Z\t11\t501.4019192774485\t1776467.0\t720
                            1970-01-01T00:00:01.099984Z\t12\t489.8953058321479\t1721982.0\t949
                            1970-01-01T00:00:01.099952Z\t13\t500.65723270440253\t1751299.0\t518
                            1970-01-01T00:00:01.099996Z\t14\t506.8769141866513\t1754301.0\tnull
                            1970-01-01T00:00:01.100000Z\t15\t497.0794058840331\t1740275.0\t824
                            1970-01-01T00:00:01.099979Z\t16\t499.3338209479228\t1706723.0\t38
                            1970-01-01T00:00:01.099951Z\t17\t492.7804469273743\t1764154.0\t698
                            1970-01-01T00:00:01.099999Z\t18\t501.4806333050608\t1773737.0\t204
                            1970-01-01T00:00:01.099957Z\t19\t501.01901034386356\t1792145.0\t712
                            1970-01-01T00:00:01.099987Z\t20\t498.1350566366541\t1715079.0\t188
                            """);

            assertQuery(query2)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -------------------------------------------------
                            | Id | Operation              | Table | Workers |
                            -------------------------------------------------
                            |  0 | Sort                   |       |       1 |
                            |  1 | └─Projection           |       |       1 |
                            |  2 |   └─Group By           |       |       1 |
                            |  3 |     └─Limit            |       |       1 |
                            |  4 |       └─Projection     |       |       1 |
                            |  5 |         └─Window       |       |       1 |
                            |  6 |           └─Table Scan | tab   |       1 |
                            -------------------------------------------------
                            
                              0 - keys: [i]
                              1 - columns: [ts, i, avg, sum, first_value]
                              2 - keys: [i]
                                  values: [last(ts) AS ts, last(avg) AS avg, last(sum) AS sum, last(first_value) AS first_value]
                              3 - limit: -100
                              4 - columns: [ts, i, avg, sum, first_value]
                              5 - functions: [avg(j), sum(j), first_value(j)]
                                  partition by: [i]
                                  order by: [ts]
                                  frame: range between 80000 preceding and current row
                            """)
                    .assertsPlan("""
                            Encode sort light
                              keys: [i]
                                SelectedRecord
                                    GroupBy vectorized: false
                                      keys: [i]
                                      values: [last(ts),last(avg),last(sum),last(first_value)]
                                        Limit value: -100 skip-rows: 999900 take-rows: 100
                                            Window
                                              functions: [avg(j) over (partition by [i] range between 80000 preceding and current row),sum(j) over (partition by [i] range between 80000 preceding and current row),first_value(j) over (partition by [i] range between 80000 preceding and current row)]
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: tab
                            """);
        });
    }

    @Test
    public void testLiftAliasesFromInnerSelect11() throws Exception {
        // test output naming
        assertMemoryLeak(() -> {
            execute("create table x ( a int, b int, c symbol, ts timestamp ) timestamp(ts) partition by DAY WAL;");
            execute("insert into x values (1,2,'3', now()), (2,3, '3', now()), (5,6,'4', now())");
            drainWalQueue();
            String query =
                    """
                            select a, b as B, c as z, count(*) as views
                            from x
                            where a = 1
                            group by a,b,z
                            """;
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Group By     |       |       1 |
                            |* 1 | └─Table Scan | x     |       1 |
                            ---------------------------------------
                            
                              0 - keys: [a, b, c AS z]
                                  values: [count() AS views]
                              1 - filter: a = 1
                            """)
                    .assertsPlan("""
                            Async JIT Group By workers: 1
                              keys: [a,b,z]
                              values: [count(*)]
                              filter: a=1
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: x
                            """);
            assertQuery(query)
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            a\tb\tz\tviews
                            1\t2\t3\t1
                            """);
        });
    }

    @Test
    public void testLiftAliasesFromInnerSelect12() throws Exception {
        // test output naming
        assertMemoryLeak(() -> {
            execute("create table x ( a int, b int, c symbol, ts timestamp ) timestamp(ts) partition by DAY WAL;");
            execute("insert into x values (1,2,'3', now()), (2,3, '3', now()), (5,6,'4', now())");
            drainWalQueue();
            String query =
                    """
                            select a, b as B, c as z, count(*) as views
                            from x
                            where a = 1
                            group by a,B,z
                            """;
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Group By     |       |       1 |
                            |* 1 | └─Table Scan | x     |       1 |
                            ---------------------------------------
                            
                              0 - keys: [a, b AS B, c AS z]
                                  values: [count() AS views]
                              1 - filter: a = 1
                            """)
                    .assertsPlan("""
                            Async JIT Group By workers: 1
                              keys: [a,B,z]
                              values: [count(*)]
                              filter: a=1
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: x
                            """);
            assertQuery(query)
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            a\tB\tz\tviews
                            1\t2\t3\t1
                            """);
        });
    }

    @Test
    public void testLiftAliasesFromInnerSelect2() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, rnd.nextInt(4));

        assertMemoryLeak(() -> {
            execute("create table x ( a int, b int, c symbol, ts timestamp ) timestamp(ts) partition by DAY WAL;");
            execute("insert into x values (1,2,'3', now()), (2,3, '3', now()), (5,6,'4', now())");
            drainWalQueue();
            String query =
                    """
                            select a, b, c as z, count(*) as views
                            from x
                            where a = 1
                            group by a,b,c
                            """;
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Projection     |       |       1 |
                            |  1 | └─Group By     |       |       1 |
                            |* 2 |   └─Table Scan | x     |       1 |
                            -----------------------------------------
                            
                              0 - columns: [a, b, c AS z, views]
                              1 - keys: [a, b, c]
                                  values: [count() AS views]
                              2 - filter: a = 1
                            """)
                    .assertsPlan("""
                            SelectedRecord
                                Async JIT Group By workers: 1
                                  keys: [a,b,c]
                                  values: [count(*)]
                                  filter: a=1
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: x
                            """);
            assertQuery(query)
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            a\tb\tz\tviews
                            1\t2\t3\t1
                            """);
        });
    }

    @Test
    public void testLiftAliasesFromInnerSelect3() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, rnd.nextInt(4));

        assertMemoryLeak(() -> {
            execute("create table x ( a int, b int, c symbol, ts timestamp ) timestamp(ts) partition by DAY WAL;");
            execute("insert into x values (1,2,'3', now()), (2,3, '3', now()), (5,6,'4', now())");
            drainWalQueue();
            String query =
                    """
                            select a, b, c, count(*) as views
                            from x
                            where a = 1
                            group by a,b,c
                            """;
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Group By     |       |       1 |
                            |* 1 | └─Table Scan | x     |       1 |
                            ---------------------------------------
                            
                              0 - keys: [a, b, c]
                                  values: [count() AS views]
                              1 - filter: a = 1
                            """)
                    .assertsPlan("""
                            Async JIT Group By workers: 1
                              keys: [a,b,c]
                              values: [count(*)]
                              filter: a=1
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: x
                            """);
            assertQuery(query)
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            a\tb\tc\tviews
                            1\t2\t3\t1
                            """);
        });
    }

    @Test
    public void testLiftAliasesFromInnerSelect4() throws Exception {
        // Check that if a select-choose node is elided by the factory, the WHERE condition can
        // be retrieved from the inner PartitionFrame.
        assertMemoryLeak(() -> {
            execute("create table trades as (" +
                    "select" +
                    " timestamp_sequence(0, 15*60*1000000L) delivery_start_utc," +
                    " rnd_symbol('sf', null) seller," +
                    " rnd_symbol('sf', null) buyer," +
                    " rnd_double() volume_mw" +
                    " from long_sequence(100)" +
                    "), index(seller), index(buyer) timestamp(delivery_start_utc)");
            String expected = """
                    y_utc_15m\ty_sf_position_mw
                    1970-01-01T00:00:00.000000Z\t-0.2246301342497259
                    1970-01-01T00:30:00.000000Z\t-0.6508594025855301
                    1970-01-01T00:45:00.000000Z\t-0.9856290845874263
                    1970-01-01T01:00:00.000000Z\t-0.5093827001617407
                    1970-01-01T01:30:00.000000Z\t0.5599161804800813
                    1970-01-01T01:45:00.000000Z\t0.2390529010846525
                    1970-01-01T02:00:00.000000Z\t-0.6778564558839208
                    1970-01-01T02:15:00.000000Z\t0.38539947865244994
                    1970-01-01T02:30:00.000000Z\t-0.33608255572515877
                    1970-01-01T02:45:00.000000Z\t0.7675673070796104
                    1970-01-01T03:00:00.000000Z\t0.6217326707853098
                    1970-01-01T03:15:00.000000Z\t0.6381607531178513
                    1970-01-01T03:45:00.000000Z\t0.12026122412833129
                    1970-01-01T04:00:00.000000Z\t-0.8912587536603974
                    1970-01-01T04:15:00.000000Z\t-0.42281342727402726
                    1970-01-01T04:30:00.000000Z\t-0.7664256753596138
                    1970-01-01T05:15:00.000000Z\t-0.8847591603509142
                    1970-01-01T05:30:00.000000Z\t0.931192737286751
                    1970-01-01T05:45:00.000000Z\t0.8001121139739173
                    1970-01-01T06:00:00.000000Z\t0.92050039469858
                    1970-01-01T06:15:00.000000Z\t0.456344569609078
                    1970-01-01T06:30:00.000000Z\t0.40455469747939254
                    1970-01-01T06:45:00.000000Z\t0.5659429139861241
                    1970-01-01T07:00:00.000000Z\t-0.6821660861001273
                    1970-01-01T07:30:00.000000Z\t-0.11585982949541473
                    1970-01-01T07:45:00.000000Z\t0.8164182592467494
                    1970-01-01T08:00:00.000000Z\t0.5449155021518948
                    1970-01-01T08:30:00.000000Z\t0.49428905119584543
                    1970-01-01T08:45:00.000000Z\t-0.6551335839796312
                    1970-01-01T09:15:00.000000Z\t0.9540069089049732
                    1970-01-01T09:30:00.000000Z\t-0.03167026265669903
                    1970-01-01T09:45:00.000000Z\t-0.19751370382305056
                    1970-01-01T10:00:00.000000Z\t0.6806873134626418
                    1970-01-01T10:15:00.000000Z\t-0.24008362859107102
                    1970-01-01T10:30:00.000000Z\t-0.9455893004802433
                    1970-01-01T10:45:00.000000Z\t-0.6247427794126656
                    1970-01-01T11:00:00.000000Z\t-0.3901731258748704
                    1970-01-01T11:15:00.000000Z\t-0.10643046345788132
                    1970-01-01T11:30:00.000000Z\t0.07246172621937097
                    1970-01-01T11:45:00.000000Z\t-0.3679848625908545
                    1970-01-01T12:00:00.000000Z\t0.6697969295620055
                    1970-01-01T12:15:00.000000Z\t-0.26369335635512836
                    1970-01-01T12:45:00.000000Z\t-0.19846258365662472
                    1970-01-01T13:00:00.000000Z\t-0.8595900073631431
                    1970-01-01T13:15:00.000000Z\t0.7458169804091256
                    1970-01-01T13:30:00.000000Z\t0.4274704286353759
                    1970-01-01T14:00:00.000000Z\t-0.8291193369353376
                    1970-01-01T14:30:00.000000Z\t0.2711532808184136
                    1970-01-01T15:00:00.000000Z\t-0.8189713915910615
                    1970-01-01T15:15:00.000000Z\t0.7365115215570027
                    1970-01-01T15:30:00.000000Z\t-0.9418719455092096
                    1970-01-01T16:00:00.000000Z\t-0.05024615679069011
                    1970-01-01T16:15:00.000000Z\t-0.8952510116133903
                    1970-01-01T16:30:00.000000Z\t-0.029227696942726644
                    1970-01-01T16:45:00.000000Z\t-0.7668146556860689
                    1970-01-01T17:00:00.000000Z\t-0.05158459929273784
                    1970-01-01T17:15:00.000000Z\t-0.06846631555382798
                    1970-01-01T17:30:00.000000Z\t-0.5708643723875381
                    1970-01-01T17:45:00.000000Z\t0.7260468106076399
                    1970-01-01T18:15:00.000000Z\t-0.1010501916946902
                    1970-01-01T18:30:00.000000Z\t-0.05094182589333662
                    1970-01-01T18:45:00.000000Z\t-0.38402128906440336
                    1970-01-01T19:15:00.000000Z\t0.7694744648762927
                    1970-01-01T19:45:00.000000Z\t0.6901976778065181
                    1970-01-01T20:00:00.000000Z\t-0.5913874468544745
                    1970-01-01T20:30:00.000000Z\t-0.14261321308606745
                    1970-01-01T20:45:00.000000Z\t0.4440250924606578
                    1970-01-01T21:00:00.000000Z\t-0.09618589590900506
                    1970-01-01T21:15:00.000000Z\t-0.08675950660182763
                    1970-01-01T21:30:00.000000Z\t-0.741970173888595
                    1970-01-01T21:45:00.000000Z\t0.4167781163798937
                    1970-01-01T22:00:00.000000Z\t-0.05514933756198426
                    1970-01-01T22:30:00.000000Z\t-0.2093569947644236
                    1970-01-01T22:45:00.000000Z\t-0.8439276969435359
                    1970-01-01T23:00:00.000000Z\t-0.03973283003449557
                    1970-01-01T23:15:00.000000Z\t-0.8551850405049611
                    1970-01-01T23:45:00.000000Z\t0.6226001464598434
                    1970-01-02T00:00:00.000000Z\t-0.7195457109208119
                    1970-01-02T00:15:00.000000Z\t-0.23493793601747937
                    1970-01-02T00:30:00.000000Z\t-0.6334964081687151
                    """;
            String query = """
                    SELECT
                        delivery_start_utc as y_utc_15m,
                        sum(case
                                when seller='sf' then -1.0*volume_mw
                                when buyer='sf' then 1.0*volume_mw
                                else 0.0
                            end)
                        as y_sf_position_mw
                    FROM (
                        SELECT delivery_start_utc, seller, buyer, volume_mw FROM trades
                        WHERE
                            (seller = 'sf' OR buyer = 'sf')
                        )
                    group by y_utc_15m \
                    order by y_utc_15m""";

            assertQuery(query)
                    .timestamp("y_utc_15m")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns(expected);

            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation       | Table  | Workers |
                            -------------------------------------------
                            |  0 | Stream Group By |        |       1 |
                            |* 1 | └─Table Scan    | trades |       1 |
                            -------------------------------------------
                            
                              0 - keys: [delivery_start_utc AS y_utc_15m]
                                  values: [sum(case(seller = 'sf', -1.0 * volume_mw, buyer = 'sf', 1.0 * volume_mw, 0.0)) AS y_sf_position_mw]
                              1 - filter: seller = 'sf' OR buyer = 'sf'
                            
                            Note
                              - output ordered by y_utc_15m
                            """)
                    .assertsPlan("""
                            Async JIT Stream Group By workers: 1
                              keys: [y_utc_15m]
                              values: [sum(case([seller='sf',-1.0*volume_mw,buyer='sf',1.0*volume_mw,0.0]))]
                              filter: (seller='sf' or buyer='sf')
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: trades
                            """);
        });
    }

    @Test
    public void testLiftAliasesFromInnerSelect5() throws Exception {
        // Test aliasing a function name
        assertMemoryLeak(() -> {
            execute("create table x ( a int, b int, c symbol, ts timestamp ) timestamp(ts) partition by DAY WAL;");
            execute("insert into x values (1,2,'3', now()), (2,3, '3', now()), (5,6,'4', now())");
            execute("insert into x values (1, 5, '4', now()), (1, 3, '1', now())");
            drainWalQueue();
            String query = """
                    select a, sum(b) sum, c as z, count(*) views
                    from x
                    where a = 1
                    group by a,b,z
                    order by a,b,z
                    """;
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Projection       |       |       1 |
                            |  1 | └─Sort           |       |       1 |
                            |  2 |   └─Group By     |       |       1 |
                            |* 3 |     └─Table Scan | x     |       1 |
                            -------------------------------------------
                            
                              0 - columns: [a, sum, z, views]
                              1 - keys: [a, b, z]
                              2 - keys: [a, b, c AS z]
                                  values: [sum(b), count() AS views]
                              3 - filter: a = 1
                            """)
                    .assertsPlan("""
                            SelectedRecord
                                Encode sort light
                                  keys: [a, b, z]
                                    Async JIT Group By workers: 1
                                      keys: [a,b,z]
                                      values: [sum(b),count(*)]
                                      filter: a=1
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: x
                            """);
            assertQuery(query)
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            a\tsum\tz\tviews
                            1\t2\t3\t1
                            1\t3\t1\t1
                            1\t5\t4\t1
                            """);
        });
    }

    @Test
    public void testLiftAliasesFromInnerSelect6() throws Exception {
        // Test ClickBench Q39 plan
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE hits
                    (
                        URL string,
                        Referer string,
                        TraficSourceID int,
                        SearchEngineID short,
                        AdvEngineID short,
                        EventTime timestamp,
                        CounterID int,
                        IsRefresh short
                    ) TIMESTAMP(EventTime) PARTITION BY DAY;""");
            String query1 =
                    """
                            SELECT TraficSourceID, SearchEngineID, AdvEngineID, CASE WHEN (SearchEngineID = 0 AND AdvEngineID = 0) THEN Referer ELSE '' END AS Src, URL AS Dst, COUNT(*) AS PageViews
                            FROM hits
                            WHERE CounterID = 62 AND EventTime >= '2013-07-01T00:00:00Z' AND EventTime <= '2013-07-31T23:59:59Z' AND IsRefresh = 0
                            GROUP BY TraficSourceID, SearchEngineID, AdvEngineID, Src, Dst
                            ORDER BY PageViews DESC
                            LIMIT 1000, 1010;""";
            assertQuery(query1)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ------------------------------------------
                            | Id | Operation       | Table | Workers |
                            ------------------------------------------
                            |  0 | Top K           |       |       1 |
                            |* 1 | └─Interval Scan | hits  |       1 |
                            ------------------------------------------
                            
                              0 - keys: [PageViews desc]
                                  limit: 1000, 1010
                                  keys: [TraficSourceID, SearchEngineID, AdvEngineID, case(SearchEngineID = 0 AND AdvEngineID = 0, Referer, '') AS Src, URL AS Dst]
                              1 - intervals: EventTime in [2013-07-01, 2013-07-31T23:59:59.000001Z)
                                  filter: CounterID = 62 AND IsRefresh = 0
                            
                            Note
                              - operation 0 fuses partition merge into top-N
                            """)
                    .assertsPlan("""
                            Encode sort light lo: 1000 hi: 1010
                              keys: [PageViews desc]
                                Async JIT Group By workers: 1
                                  keys: [TraficSourceID,SearchEngineID,AdvEngineID,Src,Dst]
                                  keyFunctions: [case([(SearchEngineID=0 and AdvEngineID=0),Referer,''])]
                                  values: [count(*)]
                                  filter: (CounterID=62 and IsRefresh=0)
                                    PageFrame
                                        Row forward scan
                                        Interval forward scan on: hits
                                          intervals: [("2013-07-01T00:00:00.000000Z","2013-07-31T23:59:59.000000Z")]
                            """);
            String query2 =
                    """
                            SELECT TraficSourceID, SearchEngineID, AdvEngineID, CASE WHEN (SearchEngineID = 0 AND AdvEngineID = 0) THEN Referer ELSE '' END AS Src, URL, COUNT(*) AS PageViews
                            FROM hits
                            WHERE CounterID = 62 AND EventTime >= '2013-07-01T00:00:00Z' AND EventTime <= '2013-07-31T23:59:59Z' AND IsRefresh = 0
                            GROUP BY TraficSourceID, SearchEngineID, AdvEngineID, Src, URL
                            ORDER BY PageViews DESC
                            LIMIT 1000, 1010;""";
            assertQuery(query2)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ------------------------------------------
                            | Id | Operation       | Table | Workers |
                            ------------------------------------------
                            |  0 | Top K           |       |       1 |
                            |* 1 | └─Interval Scan | hits  |       1 |
                            ------------------------------------------
                            
                              0 - keys: [PageViews desc]
                                  limit: 1000, 1010
                                  keys: [TraficSourceID, SearchEngineID, AdvEngineID, case(SearchEngineID = 0 AND AdvEngineID = 0, Referer, '') AS Src, URL]
                              1 - intervals: EventTime in [2013-07-01, 2013-07-31T23:59:59.000001Z)
                                  filter: CounterID = 62 AND IsRefresh = 0
                            
                            Note
                              - operation 0 fuses partition merge into top-N
                            """)
                    .assertsPlan("""
                            Encode sort light lo: 1000 hi: 1010
                              keys: [PageViews desc]
                                Async JIT Group By workers: 1
                                  keys: [TraficSourceID,SearchEngineID,AdvEngineID,Src,URL]
                                  keyFunctions: [case([(SearchEngineID=0 and AdvEngineID=0),Referer,''])]
                                  values: [count(*)]
                                  filter: (CounterID=62 and IsRefresh=0)
                                    PageFrame
                                        Row forward scan
                                        Interval forward scan on: hits
                                          intervals: [("2013-07-01T00:00:00.000000Z","2013-07-31T23:59:59.000000Z")]
                            """);
            String query3 = """
                    SELECT TraficSourceID, SearchEngineID, AdvEngineID, CASE WHEN (SearchEngineID = 0 AND AdvEngineID = 0) THEN Referer ELSE '' END AS Src, URL, COUNT(*) AS PageViews, concat(lpad(cast(TraficSourceId as string), 10, '0'), lpad(cast(Referer as string), 32, '0')) as cat
                    FROM hits
                    WHERE CounterID = 62 AND EventTime >= '2013-07-01T00:00:00Z' AND EventTime <= '2013-07-31T23:59:59Z' AND IsRefresh = 0
                    GROUP BY TraficSourceID, SearchEngineID, AdvEngineID, Src, URL, cat
                    ORDER BY PageViews DESC
                    LIMIT 1000, 1010;""";
            assertQuery(query3)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ------------------------------------------
                            | Id | Operation       | Table | Workers |
                            ------------------------------------------
                            |  0 | Top K           |       |       1 |
                            |* 1 | └─Interval Scan | hits  |       1 |
                            ------------------------------------------
                            
                              0 - keys: [PageViews desc]
                                  limit: 1000, 1010
                                  keys: [TraficSourceID, SearchEngineID, AdvEngineID, case(SearchEngineID = 0 AND AdvEngineID = 0, Referer, '') AS Src, URL, concat(lpad(TraficSourceID::STRING, 10, '0'), lpad(Referer, 32, '0')) AS cat]
                              1 - intervals: EventTime in [2013-07-01, 2013-07-31T23:59:59.000001Z)
                                  filter: CounterID = 62 AND IsRefresh = 0
                            
                            Note
                              - operation 0 fuses partition merge into top-N
                            """)
                    .assertsPlan("""
                            Encode sort light lo: 1000 hi: 1010
                              keys: [PageViews desc]
                                SelectedRecord
                                    Async JIT Group By workers: 1
                                      keys: [TraficSourceID,SearchEngineID,AdvEngineID,Src,URL,cat]
                                      keyFunctions: [case([(SearchEngineID=0 and AdvEngineID=0),Referer,'']),concat([lpad(TraficSourceID::string,10,'0'),lpad(Referer,32,'0')])]
                                      values: [count(*)]
                                      filter: (CounterID=62 and IsRefresh=0)
                                        PageFrame
                                            Row forward scan
                                            Interval forward scan on: hits
                                              intervals: [("2013-07-01T00:00:00.000000Z","2013-07-31T23:59:59.000000Z")]
                            """);
        });
    }

    @Test
    public void testLiftAliasesFromInnerSelect7() throws Exception {
        // test duplicate key ordering
        assertMemoryLeak(() -> {
            execute("create table t as ( select x%2 key1, x%4 key2, x as value from long_sequence(10));");
            String query = "select key1 as k1, key2, key2, count(*) from t group by key2, k1 order by 1, 2";
            assertQuery(query)
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            k1\tkey2\tkey21\tcount
                            0\t0\t0\t2
                            0\t2\t2\t3
                            1\t1\t1\t3
                            1\t3\t3\t2
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Sort             |       |       1 |
                            |  1 | └─Projection     |       |       1 |
                            |  2 |   └─Group By     |       |       1 |
                            |  3 |     └─Table Scan | t     |       1 |
                            -------------------------------------------
                            
                              0 - keys: [k1, key2]
                              1 - columns: [k1, key2, key2 AS key21, count]
                              2 - keys: [key2, key1 AS k1]
                                  values: [count()]
                            """)
                    .assertsPlan("""
                            Encode sort light
                              keys: [k1, key2]
                                SelectedRecord
                                    Async Group By workers: 1
                                      keys: [key2,k1]
                                      values: [count(*)]
                                      filter: null
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t
                            """);
        });
    }

    @Test
    public void testLiftAliasesFromInnerSelect8() throws Exception {
        // test ordering by number
        assertMemoryLeak(() -> {
            execute("create table t as ( select x%2 as key, x as value from long_sequence(100));");
            String query = "select key+1, key, key, count(*) from t group by key order by 1,2,3 desc";
            assertQuery(query)
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            column\tkey\tkey1\tcount
                            1\t0\t0\t50
                            2\t1\t1\t50
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Sort             |       |       1 |
                            |  1 | └─Projection     |       |       1 |
                            |  2 |   └─Group By     |       |       1 |
                            |  3 |     └─Table Scan | t     |       1 |
                            -------------------------------------------
                            
                              0 - keys: [column, key, key1 desc]
                              1 - columns: [key + 1 AS column, key, key AS key1, count]
                              2 - keys: [key]
                                  values: [count()]
                            """)
                    .assertsPlan("""
                            Encode sort light
                              keys: [column, key, key1 desc]
                                VirtualRecord
                                  functions: [key+1,key,key,count]
                                    Async Group By workers: 1
                                      keys: [key]
                                      values: [count(*)]
                                      filter: null
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t
                            """);
        });
    }

    @Test
    public void testLiftAliasesFromInnerSelect9() throws Exception {
        // test args requiring de-aliasing when moved to rhs
        assertMemoryLeak(() -> {
            execute("create table t1 as (select x::int as x, x%2 as y from long_sequence(2))");
            execute("create table t2 as (select x::int as x, x%2 as y from long_sequence(2))");

            String query = "select t1.x, max(t2.y), dateadd('s', max(t2.y)::int, dateadd('d', t1.x, '2023-03-01T00:00:00') ) " +
                    "from t1 " +
                    "join t2 on t1.y = t2.y  " +
                    "group by t1.x, t2.x, dateadd('d', t1.x, '2023-03-01T00:00:00') " +
                    "order by 1, 2, 3";

            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------------
                            | Id | Operation            | Table | Workers |
                            -----------------------------------------------
                            |  0 | Sort                 |       |       1 |
                            |  1 | └─Projection         |       |       1 |
                            |  2 |   └─Group By         |       |       1 |
                            |* 3 |     └─Hash Join      |       |       1 |
                            |  4 |       ├─Table Scan   | t1    |       1 |
                            |  5 |       └─Hash Build   |       |       1 |
                            |  6 |         └─Table Scan | t2    |       1 |
                            -----------------------------------------------
                            
                              0 - keys: [x, max, dateadd]
                              1 - columns: [x, max, dateadd('s', max::INT, dateadd)]
                              2 - keys: [t1.x, t2.x AS x1, dateadd('d', t1.x, '2023-03-01T00:00:00'::TIMESTAMP)]
                                  values: [max(t2.y)]
                              3 - condition: t1.y = t2.y
                            """)
                    .assertsPlan("""
                            Encode sort light
                              keys: [x, max, dateadd]
                                VirtualRecord
                                  functions: [x,max,dateadd('s',max::int,dateadd)]
                                    Async Hash Join Group By workers: 1
                                      logicalJoinType: inner
                                      physicalJoinType: inner
                                      inputSwapped: false
                                      condition: t1.y=t2.y
                                      buildStrategy: shared
                                      buildPayload: copied when the probe is large enough
                                      keys: [x,x1,dateadd]
                                      keyFunctions: [dateadd('d',t1.x,2023-03-01T00:00:00.000000Z)]
                                      values: [max(t2.y)]
                                        Probe
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t1
                                        Build
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t2
                            """);

            assertQuery(query)
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            x\tmax\tdateadd
                            1\t1\t2023-03-02T00:00:01.000000Z
                            2\t0\t2023-03-03T00:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testLimitedOrderByLongConstant() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, rnd.nextInt(4));

        assertMemoryLeak(() -> {
            execute("create table x (sym symbol, ts timestamp) timestamp(ts) partition by day;");
            execute("insert into x values ('1','2023-01-01T00:00:00'),('1','2023-01-01T00:00:01'),('2','2023-01-01T00:00:03')");
            assertQuery("SELECT sym, first((0::timestamp)::long) latest " +
                    "FROM x " +
                    "WHERE ts IN '2023-01-01' " +
                    "ORDER BY latest DESC " +
                    "LIMIT 10;")
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            sym\tlatest
                            1\t0
                            2\t0
                            """);
        });
    }

    @Test
    public void testManyAggregatesFallbackUpdater() throws Exception {
        // This test verifies that GROUP BY queries with many aggregate functions
        // don't fail with "Bytecode is too long" error. See issue #3326.
        assertMemoryLeak(() -> {
            // change to 6k to reproduce the OG issue
            final int functionCount = 1000;
            execute("create table t (value double)");
            execute("insert into t values (1.5)");

            StringBuilder query = new StringBuilder("select ");
            StringBuilder expectedHeader = new StringBuilder();
            StringBuilder expectedValues = new StringBuilder();
            for (int i = 0; i < functionCount; i++) {
                query.append("avg(value + ").append(i).append(") avg").append(i);
                expectedHeader.append("avg").append(i);
                expectedValues.append(1.5 + i);
                if (i != functionCount - 1) {
                    query.append(", ");
                    expectedHeader.append("\t");
                    expectedValues.append("\t");
                }
            }
            query.append(" from t;");
            expectedHeader.append("\n");
            expectedValues.append("\n");

            // assertQueryNoLeakCheck's cursor memory verification is too strict, so we're using assertSql;
            // that's because non-keyed group by cursors only close their map value when the factory is closed
            assertQuery(query)
                    .noLeakCheck()
                    .returnsOnce(expectedHeader + expectedValues.toString());
        });
    }

    @Test
    public void testManyAggregatesFallbackUpdaterNoAliases() throws Exception {
        // Same as testManyAggregatesFallbackUpdater, but without aliases.
        final Rnd rnd = TestUtils.generateRandom(LOG);
        final boolean aliasExprEnabled = rnd.nextBoolean();
        setProperty(PropertyKey.CAIRO_SQL_COLUMN_ALIAS_EXPRESSION_ENABLED, Boolean.toString(aliasExprEnabled));
        assertMemoryLeak(() -> {
            final int functionCount = 1000;
            execute("create table t (value double)");
            execute("insert into t values (1.5)");

            StringBuilder query = new StringBuilder("select ");
            StringBuilder expectedHeader = new StringBuilder();
            StringBuilder expectedValues = new StringBuilder();
            for (int i = 0; i < functionCount; i++) {
                query.append("avg(value + ").append(i).append(")");
                if (aliasExprEnabled) {
                    expectedHeader.append("avg(value + ").append(i).append(")");
                } else {
                    expectedHeader.append("avg");
                    if (i > 0) {
                        expectedHeader.append(i);
                    }
                }
                expectedValues.append(1.5 + i);
                if (i != functionCount - 1) {
                    query.append(", ");
                    expectedHeader.append("\t");
                    expectedValues.append("\t");
                }
            }
            query.append(" from t;");
            expectedHeader.append("\n");
            expectedValues.append("\n");

            // assertQueryNoLeakCheck's cursor memory verification is too strict, so we're using assertSql;
            // that's because non-keyed group by cursors only close their map value when the factory is closed
            assertQuery(query.toString())
                    .noLeakCheck()
                    .returnsOnce(expectedHeader + expectedValues.toString());
        });
    }

    @Test
    public void testNestedFilterAcrossGroupByWithBindVariable() throws Exception {
        // The optimiser splits a WHERE over a GROUP BY subquery into two
        // model filters when one conjunct references the aggregated column
        // and the other references no column at all (e.g. a bind variable
        // comparison): the constant-only conjunct gets pushed past the
        // aggregate while the agg-column conjunct stays at the outer
        // level. The literal form folds the constant conjunct away so this
        // never surfaced; the bind form keeps it opaque, so codegen wraps
        // a FilteredRecordCursorFactory over another, which historically
        // tripped a constructor-time assertion. The factory now collapses
        // those into a single combined-filter wrapper.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (sym SYMBOL, ts TIMESTAMP) timestamp(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('A', '2024-01-01T00:00:00.000000Z')");

            bindVariableService.clear();
            bindVariableService.setStr("b0", "KNWL");

            assertQuery("SELECT * FROM (SELECT sym AS k, count() AS cnt FROM t)\n" +
                    "WHERE (cnt IS NOT NULL) AND (:b0::VARCHAR != 'UX')")
                    .noLeakCheck()
                    .returns("""
                            k\tcnt
                            A\t1
                            """);
        });
    }

    @Test
    public void testNestedGroupByWithExplicitGroupByClause() throws Exception {
        String expected = """
                url\tu_count\tcnt\tavg_m_sum
                RXPEHNRXGZ\t4\t4\t414.25
                DXYSBEOUOJ\t1\t1\t225.0
                SXUXIBBTGP\t2\t2\t379.5
                GWFFYUDEYY\t5\t5\t727.2
                LOFJGETJRS\t2\t2\t524.5
                ZSRYRFBVTM\t2\t2\t337.0
                VTJWCPSWHY\t1\t1\t660.0
                HGOOZZVDZJ\t1\t1\t540.0
                SHRUEDRQQU\t2\t2\t468.0
                """;
        assertQuery("""
                WITH x_sample AS (
                  SELECT id, uuid, url, sum(metric) m_sum
                  FROM x
                  WHERE ts >= '1023-03-31T00:00:00' and ts <= '2023-04-02T23:59:59'
                  GROUP BY id, uuid, url
                )
                SELECT url, count_distinct(uuid) u_count, count() cnt, avg(m_sum) avg_m_sum
                FROM x_sample
                GROUP BY url""")
                .ddl("""
                        create table x as (
                        select timestamp_sequence(100000000, 100000000) ts,
                          rnd_int(0, 10, 0) id,
                          rnd_uuid4() uuid,
                          rnd_str(10, 10, 10, 0) url,
                          rnd_long(0, 1000, 0) metric
                        from long_sequence(20)) timestamp(ts)""")
                .expectSize()
                .returns(expected);
        assertQuery("""
                WITH x_sample AS (
                  SELECT id, uuid, url, sum(metric) m_sum
                  FROM x
                  WHERE ts >= '1023-03-31T00:00:00' and ts <= '2023-04-02T23:59:59'
                  GROUP BY id, uuid, url
                )
                SELECT url, count(distinct uuid) u_count, count() cnt, avg(m_sum) avg_m_sum
                FROM x_sample
                GROUP BY url""")
                .expectSize()
                .noLeakCheck()
                .returns(expected);
    }

    @Test
    public void testNonKeyedAggOverArithmeticBind() throws Exception {
        // OPERATION (+) over a BIND_VARIABLE leaf is effectively-constant via
        // AggregateBinder.isConstantGroupingExpression, so it lifts
        // to the outer projection in a non-keyed aggregate.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x INT)");
            execute("INSERT INTO t VALUES (1), (2), (3)");
            bindVariableService.clear();
            bindVariableService.setStr("b0", "5");
            assertQuery("SELECT :b0::LONG + 1 AS e0, count() AS a0 FROM t")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns("e0\ta0\n6\t3\n");
        });
    }

    @Test
    public void testNonKeyedAggOverConstantCastNonEmpty() throws Exception {
        // Sanity check: cast and bind projections render correctly when
        // WHERE doesn't filter everything out, so the non-keyed aggregate
        // sees real rows and the lifted projection still resolves to its
        // bind / constant value at row time.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (c2 STRING)");
            execute("INSERT INTO t VALUES ('A'), ('B'), ('C')");
            String expected = "e0\ta0\nX\t3\n";
            assertQuery("SELECT 'X'::CHAR AS e0, count() AS a0 FROM t")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);
            bindVariableService.clear();
            bindVariableService.setStr("b0", "X");
            assertQuery("SELECT :b0::CHAR AS e0, count() AS a0 FROM t")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);
            bindVariableService.clear();
            bindVariableService.setStr("b0", "X");
            assertQuery("SELECT :b0 AS e0, count() AS a0 FROM t")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);
        });
    }

    @Test
    public void testNonKeyedAggOverConstantCastProjection() throws Exception {
        // Regression: a SELECT projection like 'X'::CHAR or :b0::CHAR is
        // semantically constant per query, but the constant check (now
        // AggregateBinder.isConstantGroupingExpression) rejected FUNCTION nodes whose factory
        // wasn't registered as runtime-constant. The planner then routed the projection through the
        // keyed GROUP BY path, so a WHERE that filtered out every row produced
        // an empty result instead of the single default-aggregate row a
        // non-keyed aggregate is supposed to emit. Casts over constants and
        // bind variables are now treated as effectively-constant.
        //
        // Without an explicit GROUP BY clause QuestDB returns the aggregate
        // default row (the rule); explicit GROUP BY by a constant key still
        // returns no rows on empty input (the documented exception).
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (c2 STRING)");
            execute("INSERT INTO t VALUES ('A')");
            String expected = """
                    e0\ta0
                    X\t0
                    """;
            assertQuery("SELECT 'X'::CHAR AS e0, count() AS a0 FROM t WHERE 1=0")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);
            bindVariableService.clear();
            bindVariableService.setStr("b0", "X");
            assertQuery("SELECT :b0::CHAR AS e0, count() AS a0 FROM t WHERE 1=0")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);
            bindVariableService.clear();
            bindVariableService.setStr("b0", "X");
            assertQuery("SELECT :b0 AS e0, count() AS a0 FROM t WHERE 1=0")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);
            // Explicit GROUP BY by a constant-equivalent key keeps the empty-result exception.
            // The grammar accepts column references / aliases / position numbers in GROUP
            // BY, so route the bind cases through their projection alias.
            String expectedEmpty = "e0\ta0\n";
            assertQuery("SELECT 'X'::CHAR AS e0, count() AS a0 FROM t WHERE 1=0 GROUP BY 'X'::CHAR")
                    .expectSize()
                    .noLeakCheck()
                    .returns(expectedEmpty);
            bindVariableService.clear();
            bindVariableService.setStr("b0", "X");
            assertQuery("SELECT :b0::CHAR AS e0, count() AS a0 FROM t WHERE 1=0 GROUP BY e0")
                    .expectSize()
                    .noLeakCheck()
                    .returns(expectedEmpty);
            bindVariableService.clear();
            bindVariableService.setStr("b0", "X");
            assertQuery("SELECT :b0 AS e0, count() AS a0 FROM t WHERE 1=0 GROUP BY e0")
                    .expectSize()
                    .noLeakCheck()
                    .returns(expectedEmpty);
        });
    }

    @Test
    public void testNonKeyedVectorizedAllBatchEligible() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute(
                    """
                            INSERT INTO t VALUES
                            (10, '2024-01-01T00:00:00.000000Z'),
                            (20, '2024-01-01T12:00:00.000000Z'),
                            (30, '2024-01-02T00:00:00.000000Z'),
                            (40, '2024-01-02T12:00:00.000000Z'),
                            (50, '2024-01-03T00:00:00.000000Z')"""
            );

            String query = "SELECT sum(v), min(v), max(v), count(*), avg(v), first(v), last(v) FROM t";
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Group By     |       |       1 |
                            |  1 | └─Table Scan | t     |       1 |
                            ---------------------------------------
                            
                              0 - values: [sum(v), min(v), max(v), count(), avg(v), first(v), last(v)]
                            """)
                    .assertsPlan("""
                            Async Group By workers: 1
                              vectorized: true
                              values: [sum(v),min(v),max(v),count(*),avg(v),first(v),last(v)]
                              filter: null
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: t
                            """);
            assertQuery(query)
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            sum\tmin\tmax\tcount\tavg\tfirst\tlast
                            150\t10\t50\t5\t30.0\t10\t50
                            """);
        });
    }

    @Test
    public void testNonKeyedVectorizedAllNulls() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute(
                    """
                            INSERT INTO t(ts) VALUES
                            ('2024-01-01T00:00:00.000000Z'),
                            ('2024-01-02T00:00:00.000000Z')"""
            );

            assertQuery("SELECT sum(v), min(v), max(v), count(*), avg(v), first(v), last(v), first_not_null(v), last_not_null(v) FROM t")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            sum\tmin\tmax\tcount\tavg\tfirst\tlast\tfirst_not_null\tlast_not_null
                            null\tnull\tnull\t2\tnull\tnull\tnull\tnull\tnull
                            """);
        });
    }

    @Test
    public void testNonKeyedVectorizedColumnTops() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute(
                    """
                            INSERT INTO t VALUES
                            (10, '2024-01-01T00:00:00.000000Z'),
                            (20, '2024-01-02T00:00:00.000000Z')"""
            );
            // Add a new column — older partitions will have column tops.
            execute("ALTER TABLE t ADD COLUMN v2 INT");
            execute("""
                    INSERT INTO t VALUES
                    (30, '2024-01-03T00:00:00.000000Z', 100),
                    (40, '2024-01-04T00:00:00.000000Z', 200)""");

            assertQuery("SELECT sum(v), min(v), max(v), count(*), first(v), last(v), sum(v2), first_not_null(v2), last_not_null(v2) FROM t")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            sum\tmin\tmax\tcount\tfirst\tlast\tsum1\tfirst_not_null\tlast_not_null
                            100\t10\t40\t4\t10\t40\t300\t100\t200
                            """);
        });
    }

    @Test
    public void testNonKeyedVectorizedEmptyTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");

            assertQuery("SELECT sum(v), min(v), max(v), count(*), avg(v), first(v), last(v) FROM t")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            sum\tmin\tmax\tcount\tavg\tfirst\tlast
                            null\tnull\tnull\t0\tnull\tnull\tnull
                            """);
        });
    }

    @Test
    public void testNonKeyedVectorizedFirstLastNotNull() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute(
                    """
                            INSERT INTO t VALUES
                            (null, '2024-01-01T00:00:00.000000Z'),
                            (10, '2024-01-01T12:00:00.000000Z'),
                            (20, '2024-01-02T00:00:00.000000Z'),
                            (null, '2024-01-02T12:00:00.000000Z'),
                            (30, '2024-01-03T00:00:00.000000Z'),
                            (null, '2024-01-03T12:00:00.000000Z')"""
            );

            String query = "SELECT first(v), last(v), first_not_null(v), last_not_null(v) FROM t";
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Group By     |       |       1 |
                            |  1 | └─Table Scan | t     |       1 |
                            ---------------------------------------
                            
                              0 - values: [first(v), last(v), first_not_null(v), last_not_null(v)]
                            """)
                    .assertsPlan("""
                            Async Group By workers: 1
                              vectorized: true
                              values: [first(v),last(v),first_not_null(v),last_not_null(v)]
                              filter: null
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: t
                            """);
            assertQuery(query)
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            first\tlast\tfirst_not_null\tlast_not_null
                            null\tnull\t10\t30
                            """);
        });
    }

    @Test
    public void testNonKeyedVectorizedHybridPath() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute(
                    """
                            INSERT INTO t VALUES
                            (10, '2024-01-01T00:00:00.000000Z'),
                            (20, '2024-01-01T12:00:00.000000Z'),
                            (30, '2024-01-02T00:00:00.000000Z')"""
            );

            // first(v) is batch-eligible, last(v + 1) is not (expression arg, not decomposable).
            String query = "SELECT first(v), last(v + 1) FROM t";
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Group By     |       |       1 |
                            |  1 | └─Table Scan | t     |       1 |
                            ---------------------------------------
                            
                              0 - values: [first(v), last(v + 1)]
                            """)
                    .assertsPlan("""
                            Async Group By workers: 1
                              vectorized: true
                              values: [first(v),last(v+1)]
                              filter: null
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: t
                            """);
            assertQuery(query)
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            first\tlast
                            10\t31
                            """);
        });
    }

    @Test
    public void testNonKeyedVectorizedMultipleTypes() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    """
                            CREATE TABLE t (
                                vi INT, vl LONG, vd DOUBLE, vf FLOAT, vs SHORT,
                                ts TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY"""
            );
            execute(
                    """
                            INSERT INTO t VALUES
                            (1, 100, 1.5, 1.5, 10, '2024-01-01T00:00:00.000000Z'),
                            (2, 200, 2.5, 2.5, 20, '2024-01-02T00:00:00.000000Z'),
                            (3, 300, 3.5, 3.5, 30, '2024-01-03T00:00:00.000000Z')"""
            );

            assertQuery("SELECT sum(vi), sum(vl), sum(vd), sum(vf), sum(vs), min(vi), max(vi), first(vi), last(vi) FROM t")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            sum\tsum1\tsum2\tsum3\tsum4\tmin\tmax\tfirst\tlast
                            6\t600\t7.5\t7.5\t60\t1\t3\t1\t3
                            """);
        });
    }

    @Test
    public void testNonKeyedVectorizedNotEligible() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute(
                    """
                            INSERT INTO t VALUES
                            (10, '2024-01-01T00:00:00.000000Z'),
                            (20, '2024-01-02T00:00:00.000000Z')"""
            );

            // All functions use expression args, so none are batch-eligible.
            String query = "SELECT first(v * 2), last(v + 1) FROM t";
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Group By     |       |       1 |
                            |  1 | └─Table Scan | t     |       1 |
                            ---------------------------------------
                            
                              0 - values: [first(v * 2), last(v + 1)]
                            """)
                    .assertsPlan("""
                            Async Group By workers: 1
                              vectorized: false
                              values: [first(v*2),last(v+1)]
                              filter: null
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: t
                            """);
            assertQuery(query)
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            first\tlast
                            20\t21
                            """);
        });
    }

    @Test
    public void testNonKeyedVectorizedWithFilter() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute(
                    """
                            INSERT INTO t VALUES
                            (10, '2024-01-01T00:00:00.000000Z'),
                            (20, '2024-01-01T12:00:00.000000Z'),
                            (30, '2024-01-02T00:00:00.000000Z'),
                            (40, '2024-01-02T12:00:00.000000Z')"""
            );

            // Filter disables the vectorized path.
            String query = "SELECT sum(v), count(*), first(v) FROM t WHERE v > 15";
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Group By     |       |       1 |
                            |* 1 | └─Table Scan | t     |       1 |
                            ---------------------------------------
                            
                              0 - values: [sum(v), count(), first(v)]
                              1 - filter: v > 15
                            """)
                    .assertsPlan("""
                            Async JIT Group By workers: 1
                              vectorized: false
                              values: [sum(v),count(*),first(v)]
                              filter: 15<v
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: t
                            """);
            assertQuery(query)
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            sum\tcount\tfirst
                            90\t3\t20
                            """);
        });
    }

    @Test
    public void testOrderByOnAliasedColumnAfterGroupBy() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, rnd.nextInt(4));

        assertMemoryLeak(() -> {
            execute("create table tst ( ts timestamp ) timestamp(ts);");
            execute("insert into tst values ('2023-05-29T15:30:00.000000Z')");

            execute("create table data ( dts timestamp, s symbol ) timestamp(dts);");
            execute("insert into data values ('2023-05-29T15:29:59.000000Z', 'USD')");

            // single table
            assertQuery("SELECT ts AS ref0 " +
                    "FROM tst " +
                    "GROUP BY ts " +
                    "ORDER BY ts")
                    .timestamp("ref0")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("ref0\n2023-05-29T15:30:00.000000Z\n");

            assertQuery("SELECT tst.ts AS ref0 " +
                    "FROM tst " +
                    "GROUP BY tst.ts " +
                    "ORDER BY tst.ts")
                    .timestamp("ref0")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("ref0\n2023-05-29T15:30:00.000000Z\n");

            assertQuery("SELECT tst.ts AS ref0 " +
                    "FROM tst " +
                    "GROUP BY ts " +
                    "ORDER BY tst.ts")
                    .timestamp("ref0")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("ref0\n2023-05-29T15:30:00.000000Z\n");

            assertQuery("SELECT ts AS ref0 " +
                    "FROM tst " +
                    "GROUP BY tst.ts " +
                    "ORDER BY ts")
                    .timestamp("ref0")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("ref0\n2023-05-29T15:30:00.000000Z\n");

            // joins
            for (String join : Arrays.asList("LT JOIN data ", "ASOF JOIN data ", "LEFT JOIN data on (tst.ts > data.dts) ", "INNER JOIN data on (tst.ts > data.dts) ", "CROSS JOIN data ")) {
                // a relational join yields the same rows on every evaluation in the order of tst, so the GROUP BY
                // streams them; an ASOF or LT join depends on the order of its rows
                final boolean isStreamed = !join.startsWith("LT") && !join.startsWith("ASOF");
                assertQuery("SELECT ts AS ref0, dts " +
                        "FROM tst " +
                        join +
                        "GROUP BY tst.ts, data.dts " +
                        "ORDER BY ts")
                        .timestamp("ref0")
                        .supportsRandomAccess(!isStreamed)
                        .expectSize(!isStreamed)
                        .noLeakCheck()
                        .returns("ref0\tdts\n2023-05-29T15:30:00.000000Z\t2023-05-29T15:29:59.000000Z\n");

                assertQuery("SELECT ts AS ref0, dts " +
                        "FROM tst " +
                        join +
                        "GROUP BY ts, data.dts " +
                        "ORDER BY tst.ts")
                        .timestamp("ref0")
                        .supportsRandomAccess(!isStreamed)
                        .expectSize(!isStreamed)
                        .noLeakCheck()
                        .returns("ref0\tdts\n2023-05-29T15:30:00.000000Z\t2023-05-29T15:29:59.000000Z\n");
            }
        });
    }

    @Test
    public void testSelectDistinctOnAliasedColumnWithOrderBy() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, rnd.nextInt(4));

        assertMemoryLeak(() -> {
            execute("create table tab (created timestamp, i int) timestamp(created)");
            execute("insert into tab select x::timestamp, x from long_sequence(3)");
            drainWalQueue();

            String query = "SELECT DISTINCT tab.created AS ref0 " +
                    "FROM tab " +
                    "WHERE (tab.created) IS NOT NULL " +
                    "GROUP BY tab.created " +
                    "ORDER BY tab.created";

            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            --------------------------------------------
                            | Id | Operation         | Table | Workers |
                            --------------------------------------------
                            |  0 | Projection        |       |       1 |
                            |  1 | └─Stream Group By |       |       1 |
                            |* 2 |   └─Table Scan    | tab   |       1 |
                            --------------------------------------------
                            
                              0 - columns: [created AS ref0]
                              1 - keys: [created]
                                  values: []
                              2 - filter: created IS NOT NULL
                            
                            Note
                              - output ordered by ref0
                            """)
                    .assertsPlan("""
                            SelectedRecord
                                Async JIT Stream Group By workers: 1
                                  keys: [created]
                                  filter: null!=created
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: tab
                            """);

            assertQuery(query)
                    .timestamp("ref0")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            ref0
                            1970-01-01T00:00:00.000001Z
                            1970-01-01T00:00:00.000002Z
                            1970-01-01T00:00:00.000003Z
                            """);
        });
    }

    @Test
    public void testSelectDistinctOnExpressionWithOrderBy() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, rnd.nextInt(4));

        assertMemoryLeak(() -> {
            execute("create table tab (created timestamp, i int) timestamp(created)");
            execute("insert into tab select x::timestamp, x from long_sequence(3)");
            drainWalQueue();

            String query = "SELECT DISTINCT dateadd('h', 1, tab.created) AS ref0 " +
                    "FROM tab " +
                    "WHERE (tab.created) IS NOT NULL " +
                    "GROUP BY tab.created " +
                    "ORDER BY dateadd('h', 1, tab.created)";

            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            --------------------------------------------
                            | Id | Operation         | Table | Workers |
                            --------------------------------------------
                            |  0 | Projection        |       |       1 |
                            |  1 | └─Stream Group By |       |       1 |
                            |* 2 |   └─Table Scan    | tab   |       1 |
                            --------------------------------------------
                            
                              0 - columns: [dateadd('h', 1, created) AS ref0]
                              1 - keys: [created]
                                  values: []
                              2 - filter: created IS NOT NULL
                            
                            Note
                              - output ordered by ref0
                            """)
                    .assertsPlan("""
                            VirtualRecord
                              functions: [dateadd('h',1,created)]
                                Async JIT Stream Group By workers: 1
                                  keys: [created]
                                  filter: null!=created
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: tab
                            """);

            assertQuery(query)
                    .noRandomAccess()
                    .timestamp("ref0")
                    .noLeakCheck()
                    .returns("""
                            ref0
                            1970-01-01T01:00:00.000001Z
                            1970-01-01T01:00:00.000002Z
                            1970-01-01T01:00:00.000003Z
                            """);
        });
    }

    @Test
    public void testSelectDistinctOnUnaliasedColumnWithOrderBy() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, rnd.nextInt(4));

        assertMemoryLeak(() -> {
            execute("create table tab (created timestamp, i int) timestamp(created)");
            execute("insert into tab select x::timestamp, x from long_sequence(3)");
            drainWalQueue();

            String query = "SELECT DISTINCT tab.created " +
                    "FROM tab " +
                    "WHERE (tab.created) IS NOT NULL " +
                    "GROUP BY tab.created " +
                    "ORDER BY tab.created";

            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ------------------------------------------
                            | Id | Operation       | Table | Workers |
                            ------------------------------------------
                            |  0 | Stream Group By |       |       1 |
                            |* 1 | └─Table Scan    | tab   |       1 |
                            ------------------------------------------
                            
                              0 - keys: [created]
                                  values: []
                              1 - filter: created IS NOT NULL
                            
                            Note
                              - output ordered by created
                            """)
                    .assertsPlan("""
                            Async JIT Stream Group By workers: 1
                              keys: [created]
                              filter: null!=created
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: tab
                            """);

            assertQuery(query)
                    .timestamp("created")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            created
                            1970-01-01T00:00:00.000001Z
                            1970-01-01T00:00:00.000002Z
                            1970-01-01T00:00:00.000003Z
                            """);
        });
    }

    @Test
    public void testSelectMatchingButInDifferentOrderThanGroupBy() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, rnd.nextInt(4));

        assertMemoryLeak(() -> {
            execute("create table x (" +
                    "    sym symbol," +
                    "    bid double, " +
                    "    ts timestamp " +
                    ") timestamp(ts) partition by DAY");
            execute("insert into x " +
                    " select rnd_symbol('A', 'B'), rnd_double(), dateadd('m', x::int, 0::timestamp) " +
                    " from long_sequence(20)");

            String query = "select sym, hour(ts), avg(bid) avgBid from x group by hour(ts), sym order by hour(ts), sym";
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Sort             |       |       1 |
                            |  1 | └─Projection     |       |       1 |
                            |  2 |   └─Group By     |       |       1 |
                            |  3 |     └─Table Scan | x     |       1 |
                            -------------------------------------------
                            
                              0 - keys: [hour, sym]
                              1 - columns: [sym, hour, avgBid]
                              2 - keys: [hour(ts), sym]
                                  values: [avg(bid) AS avgBid]
                            """)
                    .assertsPlan("""
                            Encode sort light
                              keys: [hour, sym]
                                SelectedRecord
                                    Async Group By workers: 1
                                      keys: [hour,sym]
                                      keyFunctions: [hour(ts)]
                                      values: [avg(bid)]
                                      filter: null
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: x
                            """);
            assertQuery(query)
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            sym\thour\tavgBid
                            A\t0\t0.4922298136511458
                            B\t0\t0.4796420804429589
                            """);
        });
    }

    @Test
    public void testStarIsNotAllowedInGroupBy() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab as (select x, x%2 as y from long_sequence(2))");
            assertError(
                    "select * from tab group by tab.*",
                    "[27] '*' is not allowed in GROUP BY"
            );
        });
    }

    @Test
    public void testSumOverSumColumn() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, rnd.nextInt(4));

        assertMemoryLeak(() -> {
            execute("create table \"avg\" as (" +
                    "select rnd_symbol('A', 'B', 'C') category, " +
                    "rnd_double() sum, " +
                    "rnd_double() count, " +
                    "timestamp_sequence(0, 100000000000) timestamp " +
                    "from long_sequence(20)" +
                    ") timestamp(timestamp) partition by DAY");

            String query = "select sum(\"sum\"), sum(\"count\"), \"category\" from \"avg\" group by \"category\" order by 3";
            assertQuery(query)
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            sum\tsum1\tcategory
                            1.920104572218119\t0.9826178313717698\tA
                            2.0117879412419453\t3.362073294894596\tB
                            6.020496469863701\t5.702005218155505\tC
                            """);

            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Sort             |       |       1 |
                            |  1 | └─Projection     |       |       1 |
                            |  2 |   └─Group By     |       |       1 |
                            |  3 |     └─Table Scan | avg   |       1 |
                            -------------------------------------------
                            
                              0 - keys: [category]
                              1 - columns: [sum, sum1, category]
                              2 - keys: [category]
                                  values: [sum(sum), sum(count) AS sum1]
                            """)
                    .assertsPlan("""
                            Encode sort light
                              keys: [category]
                                SelectedRecord
                                    GroupBy vectorized: true workers: 1
                                      keys: [category]
                                      values: [sum(sum),sum(count)]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: avg
                            """);
        });
    }

    @Test
    public void testUnionOrderByCaseOverGroupedCondition() throws Exception {
        // the ORDER BY of a set operation reads its columns, whichever expressions its last branch groups by
        assertMemoryLeak(() -> {
            createHavingTable();
            assertQuery("""
                    SELECT x FROM t WHERE x < 3
                    UNION ALL
                    SELECT x FROM t WHERE x > 2 GROUP BY x, t.x = 5
                    ORDER BY CASE WHEN x = 5 THEN 0 ELSE 1 END, x
                    """)
                    .noLeakCheck()
                    .returns("""
                            x
                            5
                            1
                            2
                            3
                            7
                            """);
            // u.x is a column of the outer u above the set operation, and of the inner one in its last branch
            execute("CREATE TABLE u (id INT, x INT)");
            execute("INSERT INTO u VALUES (1, 5), (2, 0)");
            assertQuery("""
                    SELECT u.id, d.x FROM u JOIN LATERAL (
                        SELECT x FROM t WHERE x < 3
                        UNION ALL
                        SELECT x FROM t u WHERE x > 2 GROUP BY x, u.x = 5
                        ORDER BY CASE WHEN x = 5 THEN 0 ELSE 1 END, x
                        LIMIT 1
                    ) d ORDER BY u.id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tx
                            1\t5
                            2\t5
                            """);
        });
    }

    @Test
    public void testWildcardOutsideGroupByRejected() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, x LONG, s SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE arrays (x LONG, a DOUBLE[], b DOUBLE[])");
            final String[][] cases = {
                    {"SELECT *, count() FROM t GROUP BY x", "*"},
                    {"SELECT x, count(), * FROM t GROUP BY x", "*"},
                    {"SELECT x, t.*, count() FROM t GROUP BY x", "t.*"},
                    // array_elem_sum() of two arrays adds them in each row, and a value of a row is no key here
                    {"SELECT x, array_elem_sum(a, b) FROM arrays GROUP BY x", "array_elem_sum"},
                    {"SELECT x, count(), array_elem_sum(a, b) s FROM arrays GROUP BY x", "array_elem_sum"}
            };
            for (String[] c : cases) {
                assertException(c[0], c[0].indexOf(c[1]), "not enough columns in group by");
            }
        });
    }

    @Test
    public void testWindowSpecExpressionRewrites() throws Exception {
        assertQuery("""
                SELECT x, grp, sum(v) OVER w AS running, count(*) OVER w AS n
                FROM t
                WINDOW w AS (
                    PARTITION BY grp::string, concat(
                        CASE
                            WHEN grp = 0 THEN 'a'
                            WHEN grp = 1 THEN 'b'
                            ELSE 'c'
                        END,
                        'partition'
                    )
                    ORDER BY x
                    ROWS BETWEEN (1 + 1) PRECEDING AND CURRENT ROW
                )
                ORDER BY x
                """)
                .ddl("CREATE TABLE t AS (SELECT x, x % 2 AS grp, x AS v FROM long_sequence(6))")
                .expectSize()
                .returns("""
                        x\tgrp\trunning\tn
                        1\t1\t1.0\t1
                        2\t0\t2.0\t1
                        3\t1\t4.0\t2
                        4\t0\t6.0\t2
                        5\t1\t9.0\t3
                        6\t0\t12.0\t3
                        """);
        assertQuery("""
                SELECT x, abs(sum(v) OVER (
                    PARTITION BY grp::string, concat(
                        CASE
                            WHEN grp = 0 THEN 'a'
                            WHEN grp = 1 THEN 'b'
                            ELSE 'c'
                        END,
                        'partition'
                    )
                    ORDER BY x
                    ROWS BETWEEN (1 + 1) PRECEDING AND CURRENT ROW
                )) AS running
                FROM t
                ORDER BY x
                """)
                .expectSize()
                .returns("""
                        x\trunning
                        1\t1.0
                        2\t2.0
                        3\t4.0
                        4\t6.0
                        5\t9.0
                        6\t12.0
                        """);
    }

    @Test
    public void testSumNormalisationDuplicateSelections() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k SYMBOL, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                        ('a', 10, '2024-01-01T00:00:00Z'),
                        ('a', NULL, '2024-01-01T00:01:00Z'),
                        ('a', 20, '2024-01-01T00:02:00Z'),
                        ('b', 5, '2024-01-01T00:03:00Z')
                    """);
            assertQuery("SELECT sum(v + 1) AS s1, sum(v + 1) AS s2 FROM t")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            s1\ts2
                            38\t38
                            """);
            assertQuery("SELECT sum(v + 1) AS s1, sum(v + 1) * 2 AS s2 FROM t")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            s1\ts2
                            38\t76
                            """);
            assertQuery("SELECT k, sum(v + 1) AS s1, sum(v + 1) AS s2, sum(v * 3) AS m1, sum(v * 3) AS m2 FROM t GROUP BY k ORDER BY k")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\ts1\ts2\tm1\tm2
                            a\t32\t32\t90\t90
                            b\t6\t6\t15\t15
                            """);
        });
    }

    @Test
    public void testCursorFunctionRejectedInAggregation() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_sb (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t_sb VALUES ('2024-01-01T00:00:00.000000Z', 1), ('2024-01-01T01:00:00.000000Z', 2)");

            assertQuery("SELECT x, count(), tables() FROM long_sequence(2) GROUP BY x")
                    .noLeakCheck()
                    .fails(19, "cursor function cannot be used as a column [column=tables]");
            assertQuery("SELECT x, count(), long_sequence(2) FROM long_sequence(2) GROUP BY x")
                    .noLeakCheck()
                    .fails(19, "cursor function cannot be used as a column [column=long_sequence]");
            assertQuery("SELECT x, count(), generate_series(1, 2) FROM long_sequence(2) GROUP BY x")
                    .noLeakCheck()
                    .fails(19, "cursor function cannot be used as a column [column=generate_series]");
            assertQuery("SELECT count(), tables() FROM long_sequence(2)")
                    .noLeakCheck()
                    .fails(16, "cursor function cannot be used as a column [column=tables]");
            assertQuery("SELECT DISTINCT x, tables() FROM long_sequence(2)")
                    .noLeakCheck()
                    .fails(19, "cursor function cannot be used as a column [column=tables]");
            assertQuery("SELECT DISTINCT x, long_sequence(2) FROM long_sequence(2)")
                    .noLeakCheck()
                    .fails(19, "cursor function cannot be used as a column [column=long_sequence]");
            assertQuery("SELECT ts, count(), tables() FROM t_sb SAMPLE BY 1h")
                    .noLeakCheck()
                    .fails(20, "cursor function cannot be used as a column [column=tables]");
            assertQuery("SELECT x, count(), pg_class() FROM long_sequence(2) GROUP BY x")
                    .noLeakCheck()
                    .fails(19, "column must appear in GROUP BY clause or aggregate function");
            assertQuery("SELECT (pg_catalog.pg_class()).oid AS k, count() FROM long_sequence(2) GROUP BY k ORDER BY k")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tcount
                            1\t2
                            1259\t2
                            """);
        });
    }

    @Test
    public void testWindowSpecNonSwitchCaseRewrite() throws Exception {
        // a CASE whose WHEN is not `col = const` cannot fold to a switch, so rewriteCase
        // takes its in-place else-branch; the window-spec rewrite must apply it exactly once
        assertQuery("""
                SELECT x, sum(v) OVER (
                    PARTITION BY CASE WHEN x > 3 THEN 'hi' ELSE 'lo' END
                ) AS partition_sum
                FROM t
                ORDER BY x
                """)
                .ddl("CREATE TABLE t AS (SELECT x, x AS v FROM long_sequence(6))")
                .expectSize()
                .returns("""
                        x\tpartition_sum
                        1\t6.0
                        2\t6.0
                        3\t6.0
                        4\t15.0
                        5\t15.0
                        6\t15.0
                        """);
    }

    private void assertError(String query, String errorMessage) throws Exception {
        // errorMessage is the full position-prefixed message, e.g. "[48] aggregate functions ...".
        // SqlException.getMessage() == "[" + position + "] " + flyweightMessage, so split it into the
        // position and the flyweight message and assert both via the builder's fails() terminal.
        final int close = errorMessage.indexOf(']');
        final int position = Integer.parseInt(errorMessage.substring(1, close));
        assertQuery(query).fails(position, errorMessage.substring(close + 2));
    }

    private void createCursorSubQueryTables() throws SqlException {
        execute("CREATE TABLE tb2 (rts TIMESTAMP, v INT, c1 INT) TIMESTAMP(rts) PARTITION BY DAY");
        execute("CREATE TABLE tc2 (cts TIMESTAMP, v INT) TIMESTAMP(cts) PARTITION BY DAY");
        execute("CREATE TABLE tsym (s SYMBOL, ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO tb2 VALUES
                ('2020-01-01T00:20', 5, 10),
                ('2020-01-01T01:20', 0, 20),
                ('2020-01-01T03:20', 100, 30)
                """);
        execute("""
                INSERT INTO tc2 VALUES
                ('2020-01-01T00:20', 5),
                ('2020-01-01T01:20', 0),
                ('2020-01-01T03:20', 100)
                """);
        execute("""
                INSERT INTO tsym VALUES
                ('10', '2020-01-01T00:00', 10),
                ('20', '2020-01-01T01:00', 20),
                ('7', '2020-01-01T02:00', 7)
                """);
    }

    /**
     * Fills {@code ddl} with two tables whose key k comes after rows of v of every type sum and avg read vectorized, so
     * that their NULL key starts in the wrap-up of the aggregates; and {@code queries} and {@code expected} with sum and
     * avg of each type after count(), whose wrap-up adds that key first. The rows before k: 3, 5, 10; after it, k 'a':
     * 7, 9, and in the second table k NULL: 2. Plain Java computes the rows the queries return.
     */
    private static void nullKeyWrapUpCase(ObjList<String> ddl, ObjList<String> queries, ObjList<String> expected) {
        final long[] topValues = {3, 5, 10};
        final long[] aValues = {7, 9};
        final long[] nullValues = {2};
        for (String table : new String[]{"wrap_top", "wrap_top_null"}) {
            final boolean hasNullRows = table.equals("wrap_top_null");
            ddl.add("CREATE TABLE " + table + " (s SHORT, i INT, l LONG, d DOUBLE, h LONG256, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final StringBuilder insert = new StringBuilder("INSERT INTO ").append(table).append(" VALUES ");
            for (int r = 0; r < topValues.length; r++) {
                final long v = topValues[r];
                insert.append(r > 0 ? ", " : "").append('(').append(v).append(", ").append(v).append(", ").append(v).append(", ").append(v)
                        .append(".0, '0x").append(v < 16 ? "0" : "").append(Long.toHexString(v)).append("'::LONG256, '2024-01-01T0").append(r).append(":00')");
            }
            ddl.add(insert.toString());
            ddl.add("ALTER TABLE " + table + " ADD COLUMN k SYMBOL");
            insert.setLength(0);
            insert.append("INSERT INTO ").append(table).append(" VALUES ");
            for (int r = 0; r < aValues.length + (hasNullRows ? nullValues.length : 0); r++) {
                final boolean isNullRow = r >= aValues.length;
                final long v = isNullRow ? nullValues[r - aValues.length] : aValues[r];
                insert.append(r > 0 ? ", " : "").append('(').append(v).append(", ").append(v).append(", ").append(v).append(", ").append(v)
                        .append(".0, '0x").append(v < 16 ? "0" : "").append(Long.toHexString(v)).append("'::LONG256, '2024-01-02T0").append(r).append(":00', ")
                        .append(isNullRow ? "NULL" : "'a'").append(')');
            }
            ddl.add(insert.toString());
            long nullSum = 0;
            long nullCount = 0;
            for (long v : topValues) {
                nullSum += v;
                nullCount++;
            }
            if (hasNullRows) {
                for (long v : nullValues) {
                    nullSum += v;
                    nullCount++;
                }
            }
            long aSum = 0;
            for (long v : aValues) {
                aSum += v;
            }
            final long aCount = aValues.length;
            final String[] functions = {"sum(s)", "sum(i)", "sum(l)", "sum(d)", "sum(h)", "ksum(d)", "nsum(d)", "avg(s)", "avg(i)", "avg(l)", "avg(d)"};
            for (String function : functions) {
                queries.add("SELECT k, count() c, " + function + " v FROM " + table + " ORDER BY k");
                final String nullValue;
                final String aValue;
                if (function.startsWith("avg")) {
                    nullValue = Double.toString((double) nullSum / nullCount);
                    aValue = Double.toString((double) aSum / aCount);
                } else if (function.endsWith("(d)")) {
                    nullValue = Double.toString((double) nullSum);
                    aValue = Double.toString((double) aSum);
                } else if (function.endsWith("(h)")) {
                    nullValue = "0x" + Long.toHexString(nullSum);
                    aValue = "0x" + Long.toHexString(aSum);
                } else {
                    nullValue = Long.toString(nullSum);
                    aValue = Long.toString(aSum);
                }
                expected.add("k\tc\tv\n\t" + nullCount + '\t' + nullValue + "\na\t" + aCount + '\t' + aValue + '\n');
            }
        }
    }

    /**
     * The columns of the table of {@link #testAggregatesDeclareHowTheyReadTheirArguments} an argument of the type reads,
     * one per storage width of the type, or null.
     */
    private static String[] argumentColumns(short tag, boolean isArray) {
        if (isArray) {
            return tag == ColumnType.DOUBLE ? new String[]{"arr"} : null;
        }
        return switch (tag) {
            case ColumnType.TIMESTAMP -> new String[]{"ts", "tn"};
            case ColumnType.GEOHASH -> new String[]{"g1", "g2", "g4", "g8"};
            case ColumnType.DECIMAL -> new String[]{"d8", "d16", "d32", "d64", "d128", "d256"};
            default -> {
                final String column = emptyInputArgument(tag, false, false);
                yield column == null ? null : new String[]{column};
            }
        };
    }

    private static String emptyInputQuery(FunctionFactoryDescriptor descriptor, boolean isTailConstant) {
        final StringSink call = new StringSink();
        call.put("SELECT ").put(descriptor.getName()).put('(');
        for (int i = 0, n = descriptor.getSigArgCount(); i < n; i++) {
            final int flags = descriptor.getArgTypeWithFlags(i);
            final String argument = emptyInputArgument(
                    FunctionFactoryDescriptor.toTypeTag(flags),
                    FunctionFactoryDescriptor.isConstant(flags) || isTailConstant && i > 0,
                    FunctionFactoryDescriptor.isArray(flags)
            );
            if (argument == null) {
                return null;
            }
            if (i > 0) {
                call.put(", ");
            }
            call.put(argument);
        }
        return call.put(") r FROM e").toString();
    }

    private static String emptyInputArgument(short tag, boolean isConstant, boolean isArray) {
        if (isArray) {
            return tag == ColumnType.DOUBLE ? (isConstant ? "ARRAY[0.5]" : "arr") : null;
        }
        if (isConstant) {
            return switch (tag) {
                case ColumnType.BOOLEAN -> "true";
                case ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT, ColumnType.LONG -> "4";
                case ColumnType.FLOAT -> "0.5::FLOAT";
                case ColumnType.DOUBLE -> "0.5";
                case ColumnType.CHAR, ColumnType.STRING, ColumnType.VARCHAR -> "'4'";
                case ColumnType.TIMESTAMP -> "'2024-01-01'::TIMESTAMP";
                default -> null;
            };
        }
        return switch (tag) {
            case ColumnType.BOOLEAN -> "bo";
            case ColumnType.BYTE -> "bt";
            case ColumnType.SHORT -> "sh";
            case ColumnType.CHAR -> "ch";
            case ColumnType.INT -> "i";
            case ColumnType.LONG -> "l";
            case ColumnType.FLOAT -> "f";
            case ColumnType.DOUBLE -> "d";
            case ColumnType.STRING -> "s";
            case ColumnType.SYMBOL -> "sy";
            case ColumnType.VARCHAR -> "v";
            case ColumnType.TIMESTAMP -> "ts";
            case ColumnType.DATE -> "dt";
            case ColumnType.UUID -> "u";
            case ColumnType.IPv4 -> "ip";
            case ColumnType.LONG256 -> "l256";
            case ColumnType.GEOHASH -> "g";
            case ColumnType.DECIMAL -> "dec";
            case ColumnType.BINARY -> "bin";
            default -> null;
        };
    }

    private enum Reads {
        // each update reads each computed argument
        EVERY_ROW,
        // the factory builds no aggregate whose arguments compute
        NOT_COMPUTED,
        // an update skips a computed argument
        SOME_ROWS,
        // the test cannot build the aggregate
        UNBUILT
    }

    /**
     * Updates aggregates over the rows of the table of {@link #testAggregatesDeclareHowTheyReadTheirArguments}, their
     * computed arguments reading through {@code test_latched_counter()}, which counts the reads and interrupts the update
     * at a chosen read as a wait does.
     */
    private static final class ArgumentReads implements TestLatchedCounterFunctionFactory.Callback {
        // the steps of a run, by row number: two groups take turns with row ids out of order, then the first group
        // recomputes its first row, as a WINDOW JOIN or a filled SAMPLE BY key does, and goes on
        private static final int RECOMPUTED_STEP = 12;
        private static final int[] ROWS = {4, 1, 7, 0, 9, 2, 11, 5, 3, 10, 6, 8, 5, 6, 2};
        private final TreeMap<String, Boolean> declaredRestartable = new TreeMap<>();
        private final TreeMap<String, Boolean> restartable = new TreeMap<>();
        private final SqlCompiler compiler;
        private final IntList computed = new IntList();
        private final RecordCursor cursor;
        private final IntList deltas = new IntList();
        private final RecordMetadata metadata;
        private final QueryModel model = QueryModel.FACTORY.newInstance();
        private final StringSink output = new StringSink();
        private final FunctionParser parser = new FunctionParser(configuration, engine.getFunctionFactoryCache());
        private final LongList rowIds = new LongList();
        private final StringSink uninterrupted = new StringSink();
        private String builtClass;
        private boolean isBuiltRestartable;
        private int interruptAt;
        private boolean isInterrupted;

        ArgumentReads(SqlCompiler compiler, RecordMetadata metadata, RecordCursor cursor) {
            this.compiler = compiler;
            this.metadata = metadata;
            this.cursor = cursor;
            final Record record = cursor.getRecord();
            while (cursor.hasNext()) {
                rowIds.add(record.getRowId());
            }
        }

        @Override
        public boolean onGet(Record rec, int count) {
            if (count == interruptAt && !isInterrupted) {
                isInterrupted = true;
                throw QueryPendingException.INSTANCE;
            }
            return true;
        }

        /**
         * How the aggregates the factory builds, one for each storage width of its arguments, read their computed
         * arguments. Records whether each aggregate class is restartable and what it declares.
         */
        Reads check(FunctionFactory factory, FunctionFactoryDescriptor descriptor) throws SqlException {
            int variants = 1;
            for (int i = 0, n = descriptor.getSigArgCount(); i < n; i++) {
                final int flags = descriptor.getArgTypeWithFlags(i);
                if (!FunctionFactoryDescriptor.isConstant(flags)) {
                    final String[] columns = argumentColumns(FunctionFactoryDescriptor.toTypeTag(flags), FunctionFactoryDescriptor.isArray(flags));
                    if (columns == null) {
                        return Reads.UNBUILT;
                    }
                    variants = Math.max(variants, columns.length);
                }
            }
            Reads reads = Reads.NOT_COMPUTED;
            for (int variant = 0; variant < variants; variant++) {
                final Reads variantReads = checkVariant(factory, descriptor, variant);
                if (variantReads == Reads.UNBUILT) {
                    return variantReads;
                }
                if (variantReads == Reads.SOME_ROWS || variantReads == Reads.EVERY_ROW && reads == Reads.NOT_COMPUTED) {
                    reads = variantReads;
                }
            }
            return reads;
        }

        /**
         * The classes that declare isRestartable() differently from how they behave, or that are not restartable.
         */
        void restartFailures(StringSink failures) {
            for (var entry : restartable.entrySet()) {
                final boolean isDeclared = declaredRestartable.get(entry.getKey());
                if (!entry.getValue()) {
                    failures.put(entry.getKey()).put(" changes its state before it reads its arguments").put(isDeclared ? " but declares isRestartable()\n" : "\n");
                } else if (!isDeclared) {
                    failures.put(entry.getKey()).put(" reads its arguments before it changes its state but does not declare isRestartable()\n");
                }
            }
        }

        private @Nullable ObjList<String> arguments(FunctionFactoryDescriptor descriptor, int variant, boolean isTailConstant) {
            final ObjList<String> arguments = new ObjList<>();
            computed.clear();
            for (int i = 0, n = descriptor.getSigArgCount(); i < n; i++) {
                final int flags = descriptor.getArgTypeWithFlags(i);
                final short tag = FunctionFactoryDescriptor.toTypeTag(flags);
                final boolean isArray = FunctionFactoryDescriptor.isArray(flags);
                if (FunctionFactoryDescriptor.isConstant(flags) || isTailConstant && i > 0) {
                    final String constant = emptyInputArgument(tag, true, isArray);
                    if (constant == null) {
                        return null;
                    }
                    arguments.add(constant);
                } else {
                    final String[] columns = argumentColumns(tag, isArray);
                    assert columns != null;
                    arguments.add(columns[Math.min(variant, columns.length - 1)]);
                    computed.add(i);
                }
            }
            return arguments;
        }

        private Reads checkVariant(FunctionFactory factory, FunctionFactoryDescriptor descriptor, int variant) throws SqlException {
            ObjList<String> arguments = arguments(descriptor, variant, false);
            if (!run(factory, arguments, 0, 0)) {
                // a call that needs constant arguments takes them after its first argument
                arguments = arguments(descriptor, variant, true);
                if (arguments == null || !run(factory, arguments, 0, 0)) {
                    return Reads.UNBUILT;
                }
            }
            // an argument that must read a column as it is, such as the designated timestamp, does not compute
            int computedMask = 0;
            boolean isEveryRow = true;
            for (int i = 0, n = computed.size(); i < n; i++) {
                final int argument = computed.getQuick(i);
                if (run(factory, arguments, 1 << argument, 0)) {
                    computedMask |= 1 << argument;
                    for (int step = 0, m = deltas.size(); step < m; step++) {
                        isEveryRow &= deltas.getQuick(step) > 0;
                    }
                }
            }
            if (computedMask == 0) {
                return Reads.NOT_COMPUTED;
            }
            Assert.assertTrue(run(factory, arguments, computedMask, 0));
            uninterrupted.clear();
            uninterrupted.put(output);
            final int readCount = TestLatchedCounterFunctionFactory.getCount();
            boolean isRestartable = true;
            for (int read = 1; read <= readCount && isRestartable; read++) {
                Assert.assertTrue(run(factory, arguments, computedMask, read));
                isRestartable = Chars.equals(uninterrupted, output);
            }
            restartable.merge(builtClass, isRestartable, Boolean::logicalAnd);
            declaredRestartable.put(builtClass, isBuiltRestartable);
            return isEveryRow ? Reads.EVERY_ROW : Reads.SOME_ROWS;
        }

        /**
         * Builds an aggregate of the factory over {@code arguments}, those in {@code computedMask} computed, and updates
         * its groups, interrupting the update at the read {@code interruptAt} once, after which the update repeats.
         * Prints the groups to {@link #output} and the reads of each update to {@link #deltas}; false when the factory
         * does not build the aggregate.
         */
        private boolean run(FunctionFactory factory, ObjList<String> arguments, int computedMask, int interruptAt) throws SqlException {
            TestLatchedCounterFunctionFactory.reset(this);
            this.interruptAt = interruptAt;
            isInterrupted = false;
            final ObjList<Function> args = new ObjList<>();
            final IntList positions = new IntList();
            final Function built;
            try {
                for (int i = 0, n = arguments.size(); i < n; i++) {
                    final String argument = arguments.getQuick(i);
                    model.clear();
                    String text = argument;
                    if ((computedMask & (1 << i)) != 0) {
                        // CASE computes a SYMBOL as text
                        text = "CASE WHEN test_latched_counter() THEN " + argument + " END";
                        if (ColumnType.isSymbol(metadata.getColumnType(argument))) {
                            text = "(" + text + ")::SYMBOL";
                        }
                    }
                    args.add(parser.parseFunction(compiler.testParseExpression(text, model), metadata, sqlExecutionContext));
                    positions.add(0);
                }
                built = factory.newInstance(0, args, positions, configuration, sqlExecutionContext);
            } catch (SqlException | CairoException | ImplicitCastException | UnsupportedOperationException e) {
                Misc.freeObjList(args);
                return false;
            }
            if (!(built instanceof GroupByFunction function)) {
                Misc.free(built);
                return false;
            }
            builtClass = function.getClass().getName().substring(function.getClass().getPackageName().length() + 1);
            isBuiltRestartable = function.isRestartable();
            output.clear();
            deltas.clear();
            final ArrayColumnTypes valueTypes = new ArrayColumnTypes();
            function.initValueTypes(valueTypes);
            final int valueCount = Math.max(valueTypes.getColumnCount(), 1);
            try (
                    function;
                    GroupByAllocator allocator = GroupByAllocatorFactory.createAllocator(configuration);
                    SimpleMapValue first = new SimpleMapValue(valueCount);
                    SimpleMapValue second = new SimpleMapValue(valueCount)
            ) {
                function.setAllocator(allocator);
                function.init(cursor, sqlExecutionContext);
                final Record record = cursor.getRecordB();
                try {
                    for (int step = 0; step < ROWS.length; step++) {
                        final int row = ROWS[step];
                        cursor.recordAt(record, rowIds.getQuick(row));
                        final SimpleMapValue value = step < RECOMPUTED_STEP && (step & 1) == 1 ? second : first;
                        final int before = TestLatchedCounterFunctionFactory.getCount();
                        while (true) {
                            try {
                                if (step < 2) {
                                    function.computeFirst(value, record, row);
                                } else if (step == RECOMPUTED_STEP) {
                                    function.recomputeFirst(value, record, row);
                                } else {
                                    function.computeNext(value, record, row);
                                }
                                break;
                            } catch (QueryPendingException e) {
                                // the update repeats, as the batch engine repeats it after the wait
                            }
                        }
                        deltas.add(TestLatchedCounterFunctionFactory.getCount() - before);
                    }
                    final GenericRecordMetadata outputMetadata = new GenericRecordMetadata();
                    outputMetadata.add(new TableColumnMetadata("r", function.getType(), IndexType.NONE, 0, false, null));
                    final ObjList<Function> outputs = new ObjList<>();
                    outputs.add(function);
                    final VirtualRecord group = new VirtualRecord(outputs);
                    group.of(first);
                    CursorPrinter.printColumn(group, outputMetadata, 0, output);
                    output.put('\t');
                    group.of(second);
                    CursorPrinter.printColumn(group, outputMetadata, 0, output);
                } catch (CairoException | ImplicitCastException e) {
                    output.put("error: ").put(e.getMessage());
                }
            }
            return true;
        }
    }
}
