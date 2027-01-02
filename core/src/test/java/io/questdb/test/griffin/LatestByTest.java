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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.griffin.engine.table.AsyncFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncJitFilteredRecordCursorFactory;
import io.questdb.jit.JitUtil;
import io.questdb.mp.WorkerPool;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.TestTimestampType;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.BindVarTuple;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.util.Arrays;
import java.util.Collection;

@RunWith(Parameterized.class)
public class LatestByTest extends AbstractCairoTest {
    private final TestTimestampType timestampType;

    public LatestByTest(TestTimestampType timestampType) {
        this.timestampType = timestampType;
    }

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> data() {
        return Arrays.asList(new Object[][]{
                {TestTimestampType.MICRO}, {TestTimestampType.NANO}
        });
    }

    @Test
    public void testLatestByAllIndexedWithPrefixesAndSubQueryBound() throws Exception {
        // extractWithin() fills the outer query's WITHIN prefixes before WhereClauseParser compiles
        // the scalar sub-query bound. The sub-query runs a LATEST ON ... WITHIN of its own, which
        // must not replace the prefixes the outer LatestByAllIndexed factory filters by.
        setProperty(PropertyKey.QUERY_WITHIN_LATEST_BY_OPTIMISATION_ENABLED, "true");
        assertMemoryLeak(() -> {
            Assert.assertTrue(configuration.useWithinLatestByOptimisation());
            execute("CREATE TABLE geo (s SYMBOL INDEX, v DOUBLE, g GEOHASH(8c), ts "
                    + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO geo VALUES
                    ('a', 1, #46swgj10, '2024-01-02'),
                    ('b', 2, #u33d8b12, '2024-01-02'),
                    ('c', 3, #46swgj10, '2023-12-30')
                    """);
            execute("CREATE TABLE geo2 (s SYMBOL INDEX, v DOUBLE, g GEOHASH(8c), ts "
                    + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO geo2 VALUES
                    ('x', 5, #u33d8b12, '2024-01-01'),
                    ('y', 6, #46swgj10, '2023-12-01')
                    """);
            // The sub-query returns 2024-01-01, the latest row of geo2 within #u33d8b12. Of the
            // two geo rows after it, only 'a' lies within #46swgj10.
            final String bound = "ts > (SELECT ts FROM geo2 WHERE g WITHIN (#u33d8b12) LATEST ON ts PARTITION BY s)";
            // the prefix of #46swgj10
            final String outerPrefixFilter = "filter: g within(\"0010000110110001110001111100010000100000\")";
            final String expected = """
                    s\tv
                    a\t1.0
                    """;
            // This test switches configuration and the generator keeps WITHIN prefixes between
            // compilations; keep this compiler local, as assertLatestKeyWithinFallback() does.
            try (SqlCompiler compiler = new SqlCompilerImpl(engine)) {
                final String withinFirst = "SELECT s, v FROM geo WHERE g WITHIN (#46swgj10) AND " + bound + " LATEST ON ts PARTITION BY s";
                assertQuery(withinFirst).withCompiler(compiler).noLeakCheck().expectSize().returns(expected);
                assertQuery(withinFirst).withCompiler(compiler).noLeakCheck()
                        .withBatchPlanContaining("Latest By", "Index Scan", "within(g, GEOHASH(8c) constant)", "Subquery #1")
                        .assertsPlanContaining(outerPrefixFilter);
                final String boundFirst = "SELECT s, v FROM geo WHERE " + bound + " AND g WITHIN (#46swgj10) LATEST ON ts PARTITION BY s";
                assertQuery(boundFirst).withCompiler(compiler).noLeakCheck().expectSize().returns(expected);
                assertQuery(boundFirst).withCompiler(compiler).noLeakCheck()
                        .withBatchPlanContaining("Latest By", "Index Scan", "within(g, GEOHASH(8c) constant)", "Subquery #1")
                        .assertsPlanContaining(outerPrefixFilter);
                // without a WITHIN of its own, the outer query must not filter by the sub-query's prefixes
                assertQuery("SELECT s, v FROM geo WHERE " + bound + " LATEST ON ts PARTITION BY s")
                        .withCompiler(compiler)
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                s\tv
                                a\t1.0
                                b\t2.0
                                """);
            }
        });
    }

    @Test
    public void testLatestOnOverVolatileProjectionKeepsChosenValues() throws Exception {
        // The projections draw their random values from seeded generators, so each execution computes the same rows;
        // a table holding those rows is the oracle. LATEST ON keeps the values it chose its winners by: reading a
        // winner again would draw new random values, giving one key twice or a key the winner never had. The input is
        // ten thousand rows, more than the latest rows the cursor keeps before it drops superseded copies.
        final String[] projections = {
                "SELECT x::timestamp ts, rnd_symbol('a', 'b', 'c', NULL) k, rnd_int() r FROM long_sequence(10_000, 42, 7)",
                "SELECT (x / 3)::timestamp ts, rnd_int(0, 50, 0) k, rnd_long() r, rnd_str(2, 4, 1) s FROM long_sequence(10_000, 42, 7)",
                "SELECT x::timestamp ts, rnd_int(0, 5, 0) k, rnd_double() r FROM long_sequence(10_000, 42, 7) WHERE rnd_int(0, 3, 0) > 0"
        };
        assertMemoryLeak(() -> {
            for (int i = 0; i < projections.length; i++) {
                execute("CREATE TABLE latest_rows" + i + " AS (" + projections[i] + ") TIMESTAMP(ts)");
                // the winners in table order, which is the input order the plan over the projection emits them in
                final StringSink expected = new StringSink();
                printSql("SELECT * FROM latest_rows" + i + " LATEST ON ts PARTITION BY k", expected);
                assertQuery("SELECT * FROM ((" + projections[i] + ") TIMESTAMP(ts)) LATEST ON ts PARTITION BY k")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("LatestBy\n")
                        .withBatchPlanContaining("Latest By", "Function Scan")
                        .returns(expected.toString());
            }
            // over a table too a random projection has no random access, so the plan copies its rows: each key wins
            // once, and the last row wins whatever its key
            execute("CREATE TABLE t AS (SELECT x::timestamp ts FROM long_sequence(10_000)) TIMESTAMP(ts)");
            final String sql = "SELECT * FROM (SELECT ts, rnd_symbol('a', 'b', 'c', NULL) k FROM t) LATEST ON ts PARTITION BY k";
            assertQuery(sql).noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Latest By      |       |       1 |
                            |  1 | └─Projection   |       |       1 |
                            |  2 |   └─Table Scan | t     |       1 |
                            -----------------------------------------
                            
                              0 - keys: [k]
                                  timestamp: ts
                              1 - columns: [ts, rnd_symbol('a', 'b', 'c', null) AS k]
                            
                            Note
                              - output ordered by ts
                            """)
                    .assertsPlan("""
                            LatestBy
                                VirtualRecord
                                  functions: [ts,rnd_symbol([a,b,c,null])]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t
                            """);
            try (RecordCursorFactory factory = select(sql)) {
                for (int pass = 0; pass < 2; pass++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final java.util.HashSet<String> keys = new java.util.HashSet<>();
                        long maxTimestamp = Long.MIN_VALUE;
                        while (cursor.hasNext()) {
                            final CharSequence key = cursor.getRecord().getSymA(1);
                            Assert.assertTrue(String.valueOf(key), keys.add(String.valueOf(key)));
                            maxTimestamp = Math.max(maxTimestamp, cursor.getRecord().getTimestamp(0));
                        }
                        Assert.assertEquals(4, keys.size());
                        Assert.assertEquals(10_000, maxTimestamp);
                    }
                }
            }
        });
    }

    @Test
    public void testLatestByEscapedSymbolEquality() throws Exception {
        assertMemoryLeak(() -> assertLatestByEscapedSymbolPredicate("s = 'O''Brien'", "s\tv\nO'Brien\t1\n"));
    }

    @Test
    public void testLatestByEscapedSymbolExclusions() throws Exception {
        assertMemoryLeak(() -> assertLatestByEscapedSymbolPredicate(
                "s IN ('O''Brien', 'O''''Brien', 'x') AND s NOT IN ('O''Brien', 'x')",
                "s\tv\nO''Brien\t2\n"
        ));
    }

    @Test
    public void testLatestByEscapedSymbolIn() throws Exception {
        assertMemoryLeak(() -> assertLatestByEscapedSymbolPredicate(
                "s IN ('O''Brien', 'O''''Brien', NULL, '')",
                "s\tv\nO'Brien\t1\nO''Brien\t2\n\t4\n\t5\n"
        ));
    }

    @Test
    public void testLatestByEscapedSymbolNotIn() throws Exception {
        assertMemoryLeak(() -> assertLatestByEscapedSymbolPredicate(
                "s NOT IN ('O''Brien', 'x', NULL, '')",
                "s\tv\nO''Brien\t2\n"
        ));
    }

    @Test
    public void testLatestByEscapedSymbolOr() throws Exception {
        assertMemoryLeak(() -> assertLatestByEscapedSymbolPredicate("s = 'O''Brien' OR s = 'x'", "s\tv\nO'Brien\t1\nx\t3\n"));
    }

    @Test
    public void testLatestKeyPushdownAllSymbolsSkipsOlderPartitions() throws Exception {
        assertMemoryLeak(() -> {
            // An absent NULL must not keep the all-key scan searching an older partition.
            ff = failOpenForPartition("2024-01-01");
            execute("CREATE TABLE all_keys (s SYMBOL, v DOUBLE, ts " + timestampType.getTypeName()
                    + ") TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO all_keys VALUES
                    ('a', 1, '2024-01-01'),
                    ('a', 10, '2024-01-02'),
                    ('b', 20, '2024-01-02'),
                    ('a', 11, '2024-01-02')
                    """);
            String predicate = "s IN ('a', 'b', 'a', 'missing', NULL)";
            assertQuery(latestKeyQuery("all_keys", predicate, false))
                    .sizeMayVary().returns("v\n20.0\n11.0\n");
            assertQuery(latestKeyQuery("all_keys", predicate, true))
                    .sizeMayVary().returns("v\n20.0\n11.0\n");
        });
    }

    @Test
    public void testLatestKeyPushdownAbsentNullSubsetSkipsOlderPartitionsAndReusesFactory() throws Exception {
        assertMemoryLeak(() -> {
            ff = failOpenForPartition("2024-01-01");
            execute("CREATE TABLE null_subset (s SYMBOL, v DOUBLE, ts " + timestampType.getTypeName()
                    + ") TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO null_subset VALUES
                    ('c', 1, '2024-01-01'),
                    ('a', 10, '2024-01-02'),
                    ('b', 20, '2024-01-02')
                    """);
            String query = latestKeyQuery("null_subset", "s IN ('a', NULL)", false);
            String filteredQuery = latestKeyQuery("null_subset", "s IN ('a', NULL) AND v > 0", false);
            try (
                    RecordCursorFactory factory = select(query);
                    RecordCursorFactory filteredFactory = select(filteredQuery)
            ) {
                assertFactory(factory).withContext(sqlExecutionContext).expectSize().returns("v\n10.0\n");
                assertFactory(filteredFactory).withContext(sqlExecutionContext).returns("v\n10.0\n");
                execute("INSERT INTO null_subset VALUES (NULL, 30, '2024-01-03')");
                assertFactory(factory).withContext(sqlExecutionContext).expectSize().returns("v\n10.0\n30.0\n");
                assertFactory(filteredFactory).withContext(sqlExecutionContext).returns("v\n10.0\n30.0\n");
            }
        });
    }

    @Test
    public void testLatestKeyPushdownAbsentNullSingletonSkipsOlderPartitionsAndReusesFactory() throws Exception {
        assertMemoryLeak(() -> assertAbsentNullSingletonSkipsOlderPartitionsAndReusesFactory(false));
    }

    @Test
    public void testLatestByAbsentNullSingletonFilteredSkipsOlderPartitionsAndReusesFactory() throws Exception {
        assertMemoryLeak(() -> assertAbsentNullSingletonSkipsOlderPartitionsAndReusesFactory(true));
    }

    @Test
    public void testLatestByAbsentNullSingletonBindSkipsOlderPartitionsAndReusesFactory() throws Exception {
        assertMemoryLeak(() -> {
            ff = failOpenForPartition("2024-01-01");
            for (int filter = 0; filter < 2; filter++) {
                boolean isFiltered = filter == 1;
                String table = "null_bind_" + filter;
                execute("CREATE TABLE " + table + " (s SYMBOL, v DOUBLE, ts " + timestampType.getTypeName()
                        + ") TIMESTAMP(ts) PARTITION BY DAY");
                execute("INSERT INTO " + table + " VALUES " + """
                        ('a', 1, '2024-01-01'),
                        ('a', 10, '2024-01-02'),
                        ('b', 20, '2024-01-02')
                        """);
                bindVariableService.setStr("key", "a");
                String query = latestKeyQuery(table, "s = :key" + (isFiltered ? " AND v > 0" : ""), isFiltered);
                assertQuery(query)
                        .withBatchPlanContaining("Latest By", "filter: s IN (:key)")
                        .assertsPlanContaining("LatestByValueDeferredFiltered");
                try (RecordCursorFactory factory = select(query)) {
                    assertFactory(factory).withContext(sqlExecutionContext).returns("v\n10.0\n");
                    bindVariableService.setStr("key", null);
                    engine.releaseAllReaders();
                    assertFactory(factory).withContext(sqlExecutionContext).returns("v\n");
                    bindVariableService.setStr("key", "b");
                    assertFactory(factory).withContext(sqlExecutionContext).returns("v\n20.0\n");
                    bindVariableService.setStr("key", null);
                    assertFactory(factory).withContext(sqlExecutionContext).returns("v\n");
                    execute("INSERT INTO " + table + " VALUES (NULL, 30, '2024-01-03'), (NULL, -31, '2024-01-03')");
                    assertFactory(factory).withContext(sqlExecutionContext).returns(isFiltered ? "v\n30.0\n" : "v\n-31.0\n");
                    bindVariableService.setStr("key", "a");
                    assertFactory(factory).withContext(sqlExecutionContext).returns("v\n10.0\n");
                    bindVariableService.setStr("key", null);
                    assertFactory(factory).withContext(sqlExecutionContext).returns(isFiltered ? "v\n30.0\n" : "v\n-31.0\n");
                }
            }
        });
    }

    @Test
    public void testLatestByNullSingletonFindsHistoricalNullsAndColumnTops() throws Exception {
        assertMemoryLeak(() -> {
            for (int top = 0; top < 2; top++) {
                boolean hasColumnTop = top == 1;
                String table = "null_history_" + top;
                execute("CREATE TABLE " + table + " (v DOUBLE, ts " + timestampType.getTypeName()
                        + (hasColumnTop ? "" : ", s SYMBOL") + ") TIMESTAMP(ts) PARTITION BY DAY");
                execute("INSERT INTO " + table + " (v, ts) VALUES (1, '2024-01-01'), (-2, '2024-01-01')");
                if (hasColumnTop) {
                    execute("ALTER TABLE " + table + " ADD COLUMN s SYMBOL");
                }
                execute("INSERT INTO " + table + " (v, ts, s) VALUES (10, '2024-01-02', 'a'), (20, '2024-01-02', 'b')");
                for (int form = 0; form < 2; form++) {
                    String predicate = form == 0 ? "s IS NULL" : "s IN (NULL)";
                    assertQuery(latestKeyQuery(table, predicate, false))
                            .withPlanContaining("LatestByValueDeferredFiltered", "symbolFilter: s=null")
                            .withBatchPlanContaining("Latest By", "filter: s IN (null)")
                            .returns("v\n-2.0\n");
                    assertQuery(latestKeyQuery(table, predicate + " AND v > 0", true))
                            .withPlanContaining("LatestByValueDeferredFiltered", "symbolFilter: s=null")
                            .withBatchPlanContaining("Latest By", "filter: s IN (null)", "v > 0")
                            .returns("v\n1.0\n");
                }
            }
        });
    }

    @Test
    public void testLatestKeyPushdownAllSymbolsReuse() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE all_keys (s SYMBOL, v DOUBLE, ts " + timestampType.getTypeName()
                    + ") TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO all_keys VALUES ('a', 1, '2024-01-01'), ('b', 2, '2024-01-01')");
            try (RecordCursorFactory factory = select(latestKeyQuery("all_keys", "s IN ('a', 'b', NULL, 'missing')", false))) {
                assertFactory(factory).withContext(sqlExecutionContext).sizeMayVary().returns("v\n1.0\n2.0\n");
                execute("INSERT INTO all_keys VALUES ('other', 3, '2024-01-02')");
                // The previously complete selector must not admit the new, unselected symbol.
                assertFactory(factory).withContext(sqlExecutionContext).sizeMayVary().returns("v\n1.0\n2.0\n");
                execute("INSERT INTO all_keys VALUES (NULL, 4, '2024-01-03'), ('missing', 5, '2024-01-03')");
                assertFactory(factory).withContext(sqlExecutionContext).sizeMayVary().returns("v\n1.0\n2.0\n4.0\n5.0\n");
                execute("ALTER TABLE all_keys DROP PARTITION LIST '2024-01-02'");
                // Dropping rows need not remove their symbols from the dictionary.
                assertFactory(factory).withContext(sqlExecutionContext).sizeMayVary().returns("v\n1.0\n2.0\n4.0\n5.0\n");
            }
        });
    }

    @Test
    public void testLatestKeyPushdownAllSymbolsNullBoundaries() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE all_keys (s SYMBOL, v DOUBLE, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts)");
            try (RecordCursorFactory factory = select(latestKeyQuery("all_keys", "s IN ('a', 'b', NULL)", false))) {
                assertFactory(factory).withContext(sqlExecutionContext).sizeMayVary().returns("v\n");
                execute("INSERT INTO all_keys VALUES (NULL, 1, '2024-01-01'), (NULL, 2, '2024-01-01')");
                assertFactory(factory).withContext(sqlExecutionContext).sizeMayVary().returns("v\n2.0\n");
                execute("INSERT INTO all_keys VALUES ('a', 3, '2024-01-02'), ('b', 4, '2024-01-02')");
                assertFactory(factory).withContext(sqlExecutionContext).sizeMayVary().returns("v\n2.0\n3.0\n4.0\n");
            }
            assertQuery(latestKeyQuery("all_keys", "s IN ('a', 'b')", false))
                    .sizeMayVary().returns("v\n3.0\n4.0\n");
        });
    }

    @Test
    public void testLatestByAllSymbolsBindReuseAndExclusions() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE all_keys (s SYMBOL, v DOUBLE, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts)");
            execute("""
                    INSERT INTO all_keys VALUES
                    ('a', 1, '2024-01-01'), ('b', 2, '2024-01-01'),
                    ('a', 10, '2024-01-02'), ('b', 20, '2024-01-02')
                    """);
            bindVariableService.setStr("key", "b");
            try (RecordCursorFactory factory = select(latestKeyQuery("all_keys", "s IN ('a', :key, NULL)", true))) {
                assertFactory(factory).withContext(sqlExecutionContext).sizeMayVary().returns("v\n10.0\n20.0\n");
                bindVariableService.setStr("key", "missing");
                // The absent NULL cannot stand in for the missing non-NULL key in the coverage count.
                assertFactory(factory).withContext(sqlExecutionContext).sizeMayVary().returns("v\n10.0\n");
                bindVariableService.setStr("key", "b");
                assertFactory(factory).withContext(sqlExecutionContext).sizeMayVary().returns("v\n10.0\n20.0\n");
            }
            assertQuery(latestKeyQuery("all_keys", "s IN ('a', 'b', NULL) AND s NOT IN ('b')", true))
                    .sizeMayVary().returns("v\n10.0\n");
            assertQuery(latestKeyQuery("all_keys", "s IN ('a', 'b', NULL) AND v < 10", true))
                    .sizeMayVary().returns("v\n1.0\n2.0\n");
        });
    }

    @Test
    public void testLatestKeyPushdownFeasibility() throws Exception {
        assertMemoryLeak(() -> {
            assertLatestKeyFeasibility("plain", "");
            assertLatestKeyFeasibility("indexed", " INDEX");
        });
    }

    @Test
    public void testLatestKeyPushdownFeasibilityCovering() throws Exception {
        assertMemoryLeak(() -> assertLatestKeyFeasibility("covering", " INDEX TYPE POSTING INCLUDE (v)"));
    }

    @Test
    public void testLatestKeyPushdownFeasibilityWithoutWithinOptimisation() throws Exception {
        setProperty(PropertyKey.QUERY_WITHIN_LATEST_BY_OPTIMISATION_ENABLED, "false");
        assertMemoryLeak(() -> {
            Assert.assertFalse(configuration.useWithinLatestByOptimisation());
            assertLatestKeyFeasibility("indexed", " INDEX");
        });
    }

    @Test
    public void testLatestKeyPushdownBindFeasibility() throws Exception {
        assertMemoryLeak(() -> {
            for (int index = 0; index < 2; index++) {
                for (int type = 0; type < 2; type++) {
                    for (int syntax = 0; syntax < 2; syntax++) {
                        String table = "binds_" + index + "_" + type + "_" + syntax;
                        createLatestKeyFixture(table, index == 1 ? " INDEX" : "");
                        boolean isVarchar = type == 1;
                        boolean isNamed = syntax == 1;
                        String predicate = "s = " + (isNamed ? ":key" : "$1");
                        setLatestKeyBind(bindVariableService, isVarchar, isNamed, null);
                        final String bindRef = isNamed ? ":key" : "$1";
                        assertQuery(latestKeyQuery(table, predicate, false))
                                .withBatchPlanContaining("Latest By", index == 0 ? "filter: s IN (" + bindRef + ")" : "keys: s = " + bindRef)
                                .assertsPlanContaining(index == 0 ? "symbolFilter:" : "Filter filter:");
                        try (
                                RecordCursorFactory wrapped = select(latestKeyQuery(table, predicate, false));
                                RecordCursorFactory pushed = index == 0 ? select(latestKeyQuery(table, predicate, true)) : null;
                                SqlExecutionContextImpl otherContext = new SqlExecutionContextImpl(engine, 1)
                        ) {
                            for (int value = 0; value < 6; value++) {
                                String key = switch (value) {
                                    case 1, 5 -> "a";
                                    case 2 -> "é";
                                    case 3 -> "missing";
                                    default -> null;
                                };
                                String expected = switch (value) {
                                    case 1, 5 -> "v\n11.0\n";
                                    case 2 -> "v\n40.0\n";
                                    case 3 -> "v\n";
                                    default -> "v\n31.0\n";
                                };
                                setLatestKeyBind(bindVariableService, isVarchar, isNamed, key);
                                assertFactory(wrapped).withContext(sqlExecutionContext).sizeMayVary().returns(expected);
                                if (pushed != null) {
                                    assertFactory(pushed).withContext(sqlExecutionContext).sizeMayVary().returns(expected);
                                }
                                if (value == 3) {
                                    execute("INSERT INTO " + table + " VALUES ('missing', 50, '2024-01-04')");
                                    assertFactory(wrapped).withContext(sqlExecutionContext).sizeMayVary().returns("v\n50.0\n");
                                    if (pushed != null) {
                                        assertFactory(pushed).withContext(sqlExecutionContext).sizeMayVary().returns("v\n50.0\n");
                                    }
                                }
                            }
                            BindVariableServiceImpl otherBinds = new BindVariableServiceImpl(configuration);
                            otherContext.with(AllowAllSecurityContext.INSTANCE, otherBinds);
                            setLatestKeyBind(otherBinds, isVarchar, isNamed, "é");
                            assertFactory(wrapped).withContext(otherContext).sizeMayVary().returns("v\n40.0\n");
                            if (pushed != null) {
                                assertFactory(pushed).withContext(otherContext).sizeMayVary().returns("v\n40.0\n");
                            }
                        }
                        bindVariableService.clear();
                    }
                }
            }
        });
    }

    @Test
    public void testLatestKeyPushdownInitiallyAbsentNull() throws Exception {
        assertMemoryLeak(() -> {
            for (int index = 0; index < 2; index++) {
                for (int form = 0; form < 5; form++) {
                    String table = "nulls_" + index + "_" + form;
                    execute("CREATE TABLE " + table + " (s SYMBOL" + (index == 1 ? " INDEX" : "")
                            + ", v DOUBLE, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts)");
                    execute("INSERT INTO " + table + " VALUES ('a', 11, '2024-01-01'), ('other', 99, '2024-01-01')");
                    String predicate = switch (form) {
                        case 0 -> "s IS NULL";
                        case 1 -> "s IN (NULL)";
                        case 2 -> "s IN ('a', NULL)";
                        case 3 -> "s = 'a' OR s IS NULL";
                        default -> "NULL = s OR s = NULL";
                    };
                    String pushedPredicate = switch (form) {
                        case 3 -> "s IN ('a', NULL)";
                        case 4 -> "s IN (NULL)";
                        default -> predicate;
                    };
                    try (
                            RecordCursorFactory wrapped = select(latestKeyQuery(table, predicate, false));
                            RecordCursorFactory pushed = select(latestKeyQuery(table, pushedPredicate, true))
                    ) {
                        String before = form == 2 || form == 3 ? "v\n11.0\n" : "v\n";
                        assertFactory(wrapped).withContext(sqlExecutionContext).sizeMayVary().returns(before);
                        assertFactory(pushed).withContext(sqlExecutionContext).sizeMayVary().returns(before);
                        execute("INSERT INTO " + table + " VALUES (NULL, 30, '2024-01-02'), (NULL, 31, '2024-01-02')");
                        String after = form == 2 || form == 3 ? "v\n11.0\n31.0\n" : "v\n31.0\n";
                        assertFactory(wrapped).withContext(sqlExecutionContext).sizeMayVary().returns(after);
                        assertFactory(pushed).withContext(sqlExecutionContext).sizeMayVary().returns(after);
                    }
                }
            }
        });
    }

    @Test
    public void testLatestKeyPushdownAliasesAndPayloads() throws Exception {
        assertMemoryLeak(() -> {
            for (int index = 0; index < 2; index++) {
                String table = "aliases_" + index;
                createLatestKeyFixture(table, index == 1 ? " INDEX" : "");
                String keyPlan = index == 1 ? "Index backward scan" : "symbolFilter:";
                String batchKeyPlan = index == 1 ? "keys: s = 'a'" : "filter: s IN ('a')";
                assertQuery("SELECT p FROM (SELECT s k, v p FROM " + table + " LATEST ON ts PARTITION BY s) WHERE k = 'a'")
                        .withPlanContaining(keyPlan).withPlanNotContaining("Filter filter:")
                        .withBatchPlanContaining("Latest By", batchKeyPlan).withBatchPlanNotContaining("Filter")
                        .sizeMayVary().returns("p\n11.0\n");
                assertQuery("SELECT q.v FROM (SELECT s, v FROM " + table + " LATEST ON ts PARTITION BY s) q WHERE q.s = 'a'")
                        .withPlanContaining(keyPlan).withPlanNotContaining("Filter filter:")
                        .withBatchPlanContaining("Latest By", batchKeyPlan).withBatchPlanNotContaining("Filter")
                        .sizeMayVary().returns("v\n11.0\n");
                execute("INSERT INTO " + table + " VALUES ('', NULL, '2024-01-04'), ('long_key', 60, '2024-01-04')");
                assertLatestKeyPair(table, "s = ''", "s = ''", "v\nnull\n");
                assertLatestKeyPair(table, "s = 'long_key'", "s = 'long_key'", "v\n60.0\n");
                bindVariableService.setStr("key", "a");
                assertQuery(latestKeyQuery(table, ":key = s", false))
                        .withPlanContaining(index == 1 ? "Filter filter:" : "symbolFilter:")
                        .withBatchPlanContaining("Latest By", index == 1 ? "keys: s = :key" : "filter: s IN (:key)")
                        .withBatchPlanNotContaining("Filter")
                        .sizeMayVary().returns("v\n11.0\n");
            }
        });
    }

    @Test
    public void testLatestKeyPushdownQuotedDottedAliases() throws Exception {
        // A dot inside a quoted alias is not a qualifier separator. The pushdown routes the key
        // predicate through LiteralCheckingVisitor, which split on the first dot and failed its
        // pre-validated alias lookup (AssertionError, or NPE without -ea).
        assertMemoryLeak(() -> {
            for (int index = 0; index < 2; index++) {
                String table = "quoted_" + index;
                createLatestKeyFixture(table, index == 1 ? " INDEX" : "");
                String singleKeyPlan = index == 1 ? "Index backward scan" : "symbolFilter:";
                String listPlan = index == 1 ? "symbolFilter:" : "includedSymbols:";
                String batchSingleKey = index == 1 ? "keys: s = 'a'" : "filter: s IN ('a')";
                String batchListKey = index == 1 ? "keys: s IN ('a', 'b')" : "filter: s IN ('a', 'b')";
                String latest = "SELECT s AS \"key.dot\", v FROM " + table + " LATEST ON ts PARTITION BY s";
                // quoted dotted column alias, qualified by the sub-query alias
                assertQuery("SELECT v FROM (" + latest + ") q WHERE q.\"key.dot\" = 'a'")
                        .withPlanContaining(singleKeyPlan).withPlanNotContaining("Filter filter:")
                        .withBatchPlanContaining("Latest By", batchSingleKey).withBatchPlanNotContaining("Filter")
                        .sizeMayVary().returns("v\n11.0\n");
                assertQuery("SELECT v FROM (" + latest + ") q WHERE q.\"key.dot\" = 'a' OR 'b' = q.\"key.dot\" ORDER BY v")
                        .withPlanContaining(listPlan).withPlanNotContaining("Filter filter:")
                        .withBatchPlanContaining("Latest By", batchListKey).withBatchPlanNotContaining("Filter")
                        .sizeMayVary().returns("v\n11.0\n20.0\n");
                assertQuery("SELECT v FROM (" + latest + ") q WHERE q.\"key.dot\" IN ('a', 'b') ORDER BY v")
                        .withPlanContaining(listPlan).withPlanNotContaining("Filter filter:")
                        .withBatchPlanContaining("Latest By", batchListKey).withBatchPlanNotContaining("Filter")
                        .sizeMayVary().returns("v\n11.0\n20.0\n");
                // quoted dotted sub-query alias qualifying a plain column
                assertQuery("SELECT v FROM (SELECT s, v FROM " + table + " LATEST ON ts PARTITION BY s) \"t.q\" "
                        + "WHERE \"t.q\".s = 'a' OR 'b' = \"t.q\".s ORDER BY v")
                        .withPlanContaining(listPlan).withPlanNotContaining("Filter filter:")
                        .withBatchPlanContaining("Latest By", batchListKey).withBatchPlanNotContaining("Filter")
                        .sizeMayVary().returns("v\n11.0\n20.0\n");
                // the same visitor serves every sub-query pushdown, not only LATEST
                assertQuery("SELECT v FROM (SELECT s AS \"key.dot\", v FROM " + table + ") q "
                        + "WHERE q.\"key.dot\" = 'a' OR 'b' = q.\"key.dot\" ORDER BY v")
                        .sizeMayVary().returns("v\n1.0\n2.0\n10.0\n11.0\n20.0\n");
            }
        });
    }

    @Test
    public void testLatestKeyPushdownOuterResiduals() throws Exception {
        assertMemoryLeak(() -> {
            for (int index = 0; index < 2; index++) {
                String table = "residuals_" + index;
                createLatestKeyFixture(table, index == 1 ? " INDEX" : "");
                String singleKeyPlan = index == 1 ? "Index backward scan" : "symbolFilter:";
                String listPlan = index == 1 ? "symbolFilter:" : "includedSymbols:";
                String batchSingleKey = index == 1 ? "keys: s = 'a'" : "filter: s IN ('a')";
                String batchListKey = index == 1 ? "keys: s IN ('a', 'b')" : "filter: s IN ('a', 'b')";
                assertQuery(latestKeyQuery(table, "s = 'a' AND v = 1", false))
                        .withPlanContaining("Filter filter: v=1", singleKeyPlan)
                        .withBatchPlanContaining("Filter", "filter: v = 1", batchSingleKey)
                        .sizeMayVary().returns("v\n");
                assertQuery(latestKeyQuery(table, "v = 11 AND s = 'a'", false))
                        .withPlanContaining("Filter filter: v=11", singleKeyPlan)
                        .withBatchPlanContaining("Filter", "filter: v = 11", batchSingleKey)
                        .sizeMayVary().returns("v\n11.0\n");
                assertQuery(latestKeyQuery(table, "s = 'a' AND v < 10_000", false))
                        .withPlanContaining("Filter filter: v<10000", singleKeyPlan)
                        .withBatchPlanContaining("Filter", "filter: v < 10000", batchSingleKey)
                        .sizeMayVary().returns("v\n11.0\n");
                assertQuery(latestKeyQuery(table, "s IN ('a', 'b') AND v > 10", false))
                        .withPlanContaining("Filter filter: 10<v", listPlan)
                        .withBatchPlanContaining("Filter", "filter: v > 10", batchListKey)
                        .sizeMayVary().returns("v\n11.0\n20.0\n");
                assertQuery(latestKeyQuery(table, "(s = 'a' OR s = 'b') AND v > 10", false))
                        .withPlanContaining("Filter filter: 10<v", listPlan)
                        .withBatchPlanContaining("Filter", "filter: v > 10", batchListKey)
                        .sizeMayVary().returns("v\n11.0\n20.0\n");
                assertQuery("SELECT v FROM (SELECT s, v, ts FROM " + table
                        + " LATEST ON ts PARTITION BY s) WHERE s = 'a' AND ts < '2024-01-02'")
                        .withPlanContaining("Filter filter:", singleKeyPlan)
                        .withBatchPlanContaining("Filter", "filter: ts < '2024-01-02'", batchSingleKey)
                        .sizeMayVary().returns("v\n");
                assertQuery(latestKeyQuery(table, "s = 'a' AND s IN ('a', 'b')", false))
                        .withPlanContaining("Filter filter:", singleKeyPlan)
                        .withBatchPlanContaining("Latest By", batchSingleKey).withBatchPlanNotContaining("Filter")
                        .sizeMayVary().returns("v\n11.0\n");
                assertQuery(latestKeyQuery(table, "s = 'a' AND s = 'b'", false)).sizeMayVary().returns("v\n");
                execute("INSERT INTO " + table + " VALUES ('a', NULL, '2024-01-04')");
                assertQuery(latestKeyQuery(table, "s = 'a' AND v = NULL", false))
                        .withPlanContaining("Filter filter:", singleKeyPlan)
                        .withBatchPlanContaining("Filter", "filter: v IS NULL", batchSingleKey)
                        .sizeMayVary().returns("v\nnull\n");
                assertQuery(latestKeyQuery(table, "s = 'a' AND NOT (v < 10_000)", false))
                        .withPlanContaining("Filter filter: not (v<10000)", singleKeyPlan)
                        .withBatchPlanContaining("Filter", "filter: NOT v < 10000", batchSingleKey)
                        .sizeMayVary().returns("v\nnull\n");
            }
        });
    }

    @Test
    public void testLatestKeyPushdownOuterOrderAndLimit() throws Exception {
        assertMemoryLeak(() -> {
            for (int index = 0; index < 2; index++) {
                String table = "ordered_" + index;
                createLatestKeyFixture(table, index == 1 ? " INDEX" : "");
                String singleKeyPlan = index == 1 ? "Index backward scan" : "symbolFilter:";
                String listPlan = index == 1 ? "symbolFilter:" : "includedSymbols:";
                String batchSingleKey = index == 1 ? "keys: s = 'a'" : "filter: s IN ('a')";
                String batchListKey = index == 1 ? "keys: s IN ('a', 'b')" : "filter: s IN ('a', 'b')";
                assertQuery(latestKeyQuery(table, "s = 'a'", false) + " LIMIT 1")
                        .withPlanContaining(singleKeyPlan)
                        .withBatchPlanContaining("Limit", "Latest By", batchSingleKey)
                        .sizeMayVary().returns("v\n11.0\n");
                assertQuery(latestKeyQuery(table, "s IN ('a')", false) + " LIMIT 1")
                        .withPlanContaining(singleKeyPlan)
                        .withBatchPlanContaining("Limit", "Latest By", batchSingleKey)
                        .sizeMayVary().returns("v\n11.0\n");
                assertQuery(latestKeyQuery(table, "s IN ('a', 'b')", false) + " ORDER BY s DESC")
                        .withPlanContaining(listPlan)
                        .withBatchPlanContaining("Sort", "Latest By", batchListKey)
                        .sizeMayVary().returns("v\n20.0\n11.0\n");
                execute("INSERT INTO " + table + " VALUES ('c', 20, '2024-01-04'), ('d', 20, '2024-01-04')");
                assertQuery("SELECT s, v FROM (SELECT s, v FROM " + table
                        + " LATEST ON ts PARTITION BY s) WHERE s IN ('a', 'b', 'c', 'd') ORDER BY v, s LIMIT 1, 3")
                        .withPlanContaining(listPlan)
                        .withBatchPlanContaining("Top K", "Latest By", index == 1 ? "keys: s IN ('a', 'b', 'c', 'd')" : "filter: s IN ('a', 'b', 'c', 'd')")
                        .sizeMayVary().returns("s\tv\nb\t20.0\nc\t20.0\n");
                assertQuery(latestKeyQuery(table, "s IN ('a', 'b')", false) + " LIMIT 1")
                        .withPlanContaining("Filter filter:")
                        .withBatchPlanContaining("Limit", "Latest By", batchListKey).withBatchPlanNotContaining("Filter")
                        .sizeMayVary().returns("v\n11.0\n");
                assertQuery(latestKeyQuery(table, "s IN ('b', 'c', 'd')", false) + " ORDER BY v LIMIT 1")
                        .withPlanContaining("Filter filter:")
                        .withBatchPlanContaining("Top K", "Latest By", index == 1 ? "keys: s IN ('b', 'c', 'd')" : "filter: s IN ('b', 'c', 'd')")
                        .withBatchPlanNotContaining("Filter")
                        .sizeMayVary().returns("v\n20.0\n");
            }
        });
    }

    @Test
    public void testLatestKeyPushdownRejectedPredicates() throws Exception {
        assertMemoryLeak(() -> {
            createLatestKeyFixture("rejected", "");
            bindVariableService.setStr("key", "b");
            assertLatestKeyRejectedPredicate("v = 11", "v\n11.0\n");
            assertLatestKeyRejectedPredicate("s > 'a'", "v\n20.0\n40.0\n99.0\n");
            assertLatestKeyRejectedPredicate("s::STRING = 'a'", "v\n11.0\n");
            assertLatestKeyRejectedPredicate("s = 'a' AND abs(v) = 11", "v\n11.0\n");
            assertLatestKeyRejectedPredicate("s = 'a' AND v = v", "v\n11.0\n");
            assertLatestKeyRejectedPredicate("s = 'a' OR v = 20", "v\n11.0\n20.0\n");
            assertLatestKeyRejectedPredicate("s = 'a' OR (s = 'b' OR v = 99)", "v\n11.0\n20.0\n99.0\n");
            assertLatestKeyRejectedPredicate("s = 'a' OR (s = 'b' AND v = 20)", "v\n11.0\n20.0\n");
            assertLatestKeyRejectedPredicate("s NOT IN ('a', 'b')", "v\n31.0\n40.0\n99.0\n");
            assertLatestKeyRejectedPredicate("s IN ('a', :key)", "v\n11.0\n20.0\n");
            assertLatestKeyRejectedPredicate("s IN (SELECT 'a'::STRING)", "v\n11.0\n");
            assertLatestKeyRejectedPredicate("s = 'a' OR s = :key", "v\n11.0\n20.0\n");
            assertLatestKeyRejectedPredicate("s = 'a' OR s IN ('b', 'é')", "v\n11.0\n20.0\n40.0\n");
            assertLatestKeyRejectedPredicate("s IN ('a', 'b') OR s IN ('é', 'other')", "v\n11.0\n20.0\n40.0\n99.0\n");
            assertQuery(latestKeyQuery("rejected", "s = 'a' AND v < rnd_double()", false))
                    .withBatchPlanContaining("Filter", "filter: s = 'a' AND v < rnd_double()", "Latest By")
                    .assertsPlanContaining("Filter filter:", "LatestByDeferredListValuesFiltered");
            bindVariableService.clear();
            assertQuery(latestKeyQuery("rejected", "s = $1", false))
                    .withBatchPlanContaining("Latest By", "filter: s IN ($1)")
                    .assertsPlanContaining("Filter filter:");
            assertQuery(latestKeyQuery("rejected", "s = :undefined", false)).failsWith("undefined bind variable");
            bindVariableService.clear();
            bindVariableService.setBin(0, null);
            assertQuery(latestKeyQuery("rejected", "s = $1", false)).failsWith("there is no matching operator `=` with the argument types: SYMBOL = BINARY");
        });
    }

    @Test
    public void testLatestKeyPushdownFoldedConstantKeys() throws Exception {
        assertMemoryLeak(() -> {
            for (int index = 0; index < 2; index++) {
                String table = "folded_" + index;
                createLatestKeyFixture(table, index == 1 ? " INDEX" : "");
                String listPlan = index == 1 ? "symbolFilter:" : "includedSymbols:";
                String batchListKey = index == 1 ? "keys: s IN ('a', 'b')" : "filter: s IN ('a', 'b')";
                assertQuery(latestKeyQuery(table, "s IN ('a', lower('B'))", false))
                        .withPlanContaining(listPlan).withPlanNotContaining("Filter filter:")
                        .withBatchPlanContaining("Latest By", batchListKey).withBatchPlanNotContaining("Filter")
                        .sizeMayVary().returns("v\n11.0\n20.0\n");
                assertQuery(latestKeyQuery(table, "s = 'a' OR s = lower('B')", false))
                        .withPlanContaining(listPlan).withPlanNotContaining("Filter filter:")
                        .withBatchPlanContaining("Latest By", batchListKey).withBatchPlanNotContaining("Filter")
                        .sizeMayVary().returns("v\n11.0\n20.0\n");
            }
        });
    }

    @Test
    public void testLatestKeyPushdownRejectedModels() throws Exception {
        assertMemoryLeak(() -> {
            createLatestKeyFixture("models", "");
            // LATEST ON emits at most one row for a single key, which no order above it can tell apart, so a selector of
            // one key moves below a computed column; one of two keys stays above it
            assertQuery("SELECT v FROM (SELECT s, v + 1 v FROM models LATEST ON ts PARTITION BY s) WHERE s = 'a'")
                    .withPlanContaining("symbolFilter: s='a'")
                    .withPlanNotContaining("Filter filter:")
                    .withBatchPlanContaining("Latest By", "filter: s IN ('a')")
                    .withBatchPlanNotContaining("Filter")
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("v\n12.0\n");
            assertLatestKeyRejectedModel("SELECT v FROM (SELECT s, v + 1 v FROM models LATEST ON ts PARTITION BY s) WHERE s IN ('a', 'b') ORDER BY v", "v\n12.0\n21.0\n");
            assertLatestKeyRejectedModel("SELECT v FROM (SELECT v s, v FROM models LATEST ON ts PARTITION BY s) WHERE s = 11", "v\n11.0\n");
            assertLatestKeyRejectedModel("SELECT v FROM (SELECT s, v FROM models WHERE v = 1 LATEST ON ts PARTITION BY s) WHERE s = 'a'", "v\n1.0\n");
            assertLatestKeyRejectedModel("SELECT v FROM (SELECT s, v FROM models WHERE ts < '2024-01-02' LATEST ON ts PARTITION BY s) WHERE s = 'a'", "v\n1.0\n");
            assertLatestKeyRejectedModel("SELECT v FROM (SELECT s, v FROM models LATEST ON ts PARTITION BY s LIMIT 1) WHERE s = 'a'", "v\n11.0\n");
            assertLatestKeyRejectedModel("SELECT v FROM (SELECT s, v FROM models LATEST ON ts PARTITION BY s ORDER BY v) WHERE s = 'a'", "v\n11.0\n");
            assertLatestKeyRejectedModel("SELECT v FROM (SELECT s, v FROM models LATEST ON ts PARTITION BY s, v) WHERE s = 'a'", "v\n1.0\n10.0\n11.0\n");
            assertLatestKeyRejectedModel("SELECT v FROM (SELECT s, v FROM models LATEST ON ts PARTITION BY v) WHERE v = 11", "v\n11.0\n");
            assertLatestKeyRejectedModel("SELECT v FROM (SELECT s, v FROM (SELECT t.s, t.v, t.ts FROM models t CROSS JOIN (SELECT 1 x)) LATEST ON ts PARTITION BY s) WHERE s = 'a'", "v\n11.0\n");
            assertLatestKeyRejectedModel("SELECT v FROM (SELECT s, v FROM (SELECT s, v, ts FROM models UNION ALL SELECT s, v, ts FROM models) LATEST ON ts PARTITION BY s) WHERE s = 'a'", "v\n11.0\n");
        });
    }

    @Test
    public void testLatestKeyPushdownInPlan() throws Exception {
        assertMemoryLeak(() -> {
            createLatestKeyFixture("plain", "");
            createLatestKeyFixture("indexed", " INDEX");
            assertLatestKeyPair("plain", "s IN ('a', 'b')", "s IN ('a', 'b')", "v\n11.0\n20.0\n");
            assertLatestKeyPair("indexed", "s IN ('a', 'b')", "s IN ('a', 'b')", "v\n11.0\n20.0\n");
        });
    }

    @Test
    public void testLatestByJitBatchBoundaries() throws Exception {
        Assume.assumeTrue(JitUtil.isJitSupported());
        assertMemoryLeak(() -> {
            final int callerJitMode = sqlExecutionContext.getJitMode();
            sqlExecutionContext.changePageFrameSizes(8193, 8193);
            try {
                execute("CREATE TABLE jit_batches (id LONG, s SYMBOL, t SYMBOL, u SYMBOL, q STRING, b BINARY, ts "
                        + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY");
                for (int rowCount : new int[]{0, 1, 2047, 2048, 2049, 4096, 4097}) {
                    execute("TRUNCATE TABLE jit_batches");
                    if (rowCount > 0) {
                        execute("INSERT INTO jit_batches SELECT x, (x % 3)::STRING::SYMBOL,"
                                + " (x % 2)::STRING::SYMBOL, 'x'::SYMBOL, CASE WHEN x % 5 = 0 THEN NULL ELSE x::STRING END,"
                                + " rnd_bin(1, 8, 2), (x / 3)::" + timestampType.getTypeName()
                                + " FROM long_sequence(" + rowCount + ")");
                    }
                    for (String keys : new String[]{"s", "s,t", "s,t,u", "id"}) {
                        for (String predicate : new String[]{
                                "id > 0", "id = 1", "id IN (1,2047,2048,2049,4096,4097)", "q != NULL AND b != NULL", "q = NULL OR b = NULL"
                        }) {
                            String query = "SELECT id FROM jit_batches WHERE " + predicate
                                    + " LATEST ON ts PARTITION BY " + keys;
                            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                            StringSink expected = new StringSink();
                            TestUtils.printSql(engine, sqlExecutionContext, query, expected);
                            for (int mode : new int[]{SqlJitMode.JIT_MODE_FORCE_SCALAR, SqlJitMode.JIT_MODE_ENABLED}) {
                                sqlExecutionContext.setJitMode(mode);
                                try (RecordCursorFactory factory = select(query)) {
                                    if (sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH) {
                                        // BatchRecordCursorFactory runs native SIMD filters instead of LEGACY JIT, so usesCompiledFilter() is false on BATCH.
                                        Assert.assertTrue(factory.usesCompiledFilter());
                                    }
                                    for (int attempt = 0; attempt < 2; attempt++) {
                                        assertFactory(factory).withContext(sqlExecutionContext).sizeMayVary().returns(expected.toString());
                                    }
                                }
                            }
                        }
                    }
                }
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
                sqlExecutionContext.setJitMode(callerJitMode);
            }
        });
    }

    @Test
    public void testLatestByJitSkipsOlderPartitions() throws Exception {
        Assume.assumeTrue(JitUtil.isJitSupported());
        assertMemoryLeak(() -> {
            sqlExecutionContext.changePageFrameSizes(1, 2);
            try {
                ff = failOpenForPartition("2024-01-01");
                execute("CREATE TABLE jit_tail (s SYMBOL INDEX, v DOUBLE, ts " + timestampType.getTypeName()
                        + ") TIMESTAMP(ts) PARTITION BY DAY");
                execute("""
                        INSERT INTO jit_tail VALUES
                        ('a', 0, '2024-01-01'),
                        ('a', 1, '2024-01-02'),
                        ('b', 2, '2024-01-02'),
                        ('a', 3, '2024-01-02'),
                        ('b', -1, '2024-01-02')
                        """);
                String query = "SELECT v FROM jit_tail WHERE v > 0 LATEST ON ts PARTITION BY s";
                for (boolean isEnabled : new boolean[]{false, true}) {
                    setProperty(PropertyKey.CAIRO_SQL_LATEST_BY_JIT_ENABLED, Boolean.toString(isEnabled));
                    for (int mode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_FORCE_SCALAR}) {
                        sqlExecutionContext.setJitMode(mode);
                        try (RecordCursorFactory factory = select(query)) {
                            if (sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH) {
                                // BatchRecordCursorFactory runs native SIMD filters instead of LEGACY JIT, so usesCompiledFilter() is false on BATCH.
                                Assert.assertEquals(isEnabled && mode != SqlJitMode.JIT_MODE_DISABLED, factory.usesCompiledFilter());
                            }
                            assertFactory(factory).withContext(sqlExecutionContext).sizeMayVary().returns("v\n2.0\n3.0\n");
                        }
                    }
                }
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testLatestByJitBindingsAndFrameFallback() throws Exception {
        Assume.assumeTrue(JitUtil.isJitSupported());
        assertMemoryLeak(() -> {
            sqlExecutionContext.changePageFrameSizes(1, 2);
            try {
                execute("CREATE TABLE jit_bind (s SYMBOL, t SYMBOL, v LONG, ts " + timestampType.getTypeName()
                        + ") TIMESTAMP(ts) PARTITION BY DAY");
                execute("INSERT INTO jit_bind VALUES ('a', 'x', 1, '2024-01-01'), ('b', 'y', 2, '2024-01-01')");
                execute("ALTER TABLE jit_bind ADD COLUMN w LONG");
                execute("INSERT INTO jit_bind VALUES ('a', 'x', 3, '2024-01-02', 3), ('b', 'y', 4, '2024-01-02', 4)");
                bindVariableService.setLong("min", 2);
                bindVariableService.setStr("symbol", "b");
                String query = "SELECT v FROM jit_bind WHERE w = NULL OR (v > :min AND s != :symbol) LATEST ON ts PARTITION BY s, t";
                sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                try (RecordCursorFactory factory = select(query)) {
                    if (sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH) {
                        // BatchRecordCursorFactory runs native SIMD filters instead of LEGACY JIT, so usesCompiledFilter() is false on BATCH.
                        Assert.assertTrue(factory.usesCompiledFilter());
                    }
                    assertFactory(factory).withContext(sqlExecutionContext).sizeMayVary().returns("v\n2\n3\n");
                    bindVariableService.setLong("min", 3);
                    bindVariableService.setStr("symbol", "a");
                    assertFactory(factory).withContext(sqlExecutionContext).sizeMayVary().returns("v\n1\n4\n");
                    BindVariableServiceImpl binds = new BindVariableServiceImpl(configuration);
                    binds.setLong("min", 0);
                    binds.setStr("symbol", null);
                    try (SqlExecutionContext context = TestUtils.createSqlExecutionCtx(engine, binds)) {
                        assertFactory(factory).withContext(context).sizeMayVary().returns("v\n3\n4\n");
                    }
                }
                try (RecordCursorFactory factory = select("SELECT v FROM jit_bind WHERE v > rnd_double() LATEST ON ts PARTITION BY s")) {
                    Assert.assertFalse(factory.usesCompiledFilter());
                }
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testLatestBySubQueryRetainsExclusions() throws Exception {
        assertMemoryLeak(() -> {
            ObjList<String> exclusions = new ObjList<>();
            exclusions.add("s NOT IN ('z', NULL)");
            exclusions.add("s NOT IN ('z', :excluded)");
            exclusions.add("s NOT IN ('z') AND s NOT IN (NULL)");
            exclusions.add("s NOT IN ('z', NULL) AND s NOT IN ('z')");
            exclusions.add("s != 'z' AND s != NULL");
            exclusions.add("s != 'z' AND s != :excluded");
            for (int index = 0; index < 3; index++) {
                String indexClause = switch (index) {
                    case 0 -> " INDEX";
                    case 1 -> " INDEX TYPE POSTING";
                    default -> "";
                };
                execute("CREATE TABLE subquery_main (s SYMBOL" + indexClause + ", v LONG, ts "
                        + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY");
                execute("""
                        INSERT INTO subquery_main VALUES
                        ('a', 1, '2024-01-01'), ('b', 2, '2024-01-01'), ('z', 3, '2024-01-01'),
                        ('a', 10, '2024-01-02'), ('b', 20, '2024-01-02'), ('z', 30, '2024-01-02')
                        """);
                execute("CREATE TABLE subquery_keys (s STRING)");
                execute("INSERT INTO subquery_keys VALUES ('a'), ('b'), ('z')");
                for (int order = 0; order < 2; order++) {
                    String predicate = order == 0
                            ? "s IN (SELECT s FROM subquery_keys) AND s NOT IN ('z')"
                            : "s NOT IN ('z') AND s IN (SELECT s FROM subquery_keys)";
                    assertQuery("SELECT s, v FROM subquery_main WHERE " + predicate
                            + " LATEST ON ts PARTITION BY s ORDER BY v").sizeMayVary().returns("s\tv\na\t10\nb\t20\n");
                }
                execute("INSERT INTO subquery_main VALUES (NULL,40,'2024-01-02'), ('b',-1,'2024-01-03')");
                execute("INSERT INTO subquery_keys VALUES (NULL)");
                bindVariableService.setStr("excluded", null);
                for (int exclusion = 0; exclusion < exclusions.size(); exclusion++) {
                    for (int order = 0; order < 2; order++) {
                        String predicate = order == 0
                                ? "s IN (SELECT s FROM subquery_keys) AND (" + exclusions.getQuick(exclusion) + ") AND v > 0"
                                : "v > 0 AND (" + exclusions.getQuick(exclusion) + ") AND s IN (SELECT s FROM subquery_keys)";
                        assertQuery("SELECT s, v FROM subquery_main WHERE " + predicate
                                + " LATEST ON ts PARTITION BY s ORDER BY v").sizeMayVary().returns("s\tv\na\t10\nb\t20\n");
                        assertQuery("SELECT s, v FROM subquery_main WHERE " + predicate + " ORDER BY v")
                                .sizeMayVary().returns("s\tv\na\t1\nb\t2\na\t10\nb\t20\n");
                    }
                }
                execute("DROP TABLE subquery_main");
                execute("DROP TABLE subquery_keys");
            }
        });
    }

    @Test
    public void testLatestBySubQueryResolvesNewTargetsOnReuse() throws Exception {
        assertMemoryLeak(() -> {
            for (String index : new String[]{"", " INDEX", " INDEX TYPE POSTING"}) {
                execute("CREATE TABLE subquery_main (s SYMBOL" + index + ", v LONG, ts "
                        + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY");
                execute("INSERT INTO subquery_main VALUES ('a',1,'2024-01-01'), ('b',2,'2024-01-01'),"
                        + " (NULL,3,'2024-01-01'), ('c',4,'2024-01-01'), ('a',5,'2024-01-02'),"
                        + " ('b',-1,'2024-01-02'), (NULL,6,'2024-01-02')");
                execute("CREATE TABLE subquery_keys (s STRING)");
                execute("INSERT INTO subquery_keys VALUES ('a'), ('a'), (NULL), ('missing')");
                try (RecordCursorFactory factory = select("SELECT v FROM subquery_main"
                        + " WHERE s IN (SELECT s FROM subquery_keys) AND v > 0 LATEST ON ts PARTITION BY s")) {
                    assertFactory(factory).withContext(sqlExecutionContext).sizeMayVary().returns("v\n5\n6\n");
                    execute("INSERT INTO subquery_keys VALUES ('c'), ('b')");
                    assertFactory(factory).withContext(sqlExecutionContext).sizeMayVary().returns("v\n2\n4\n5\n6\n");
                    execute("TRUNCATE TABLE subquery_keys");
                    execute("INSERT INTO subquery_keys VALUES ('c'), ('b')");
                    assertFactory(factory).withContext(sqlExecutionContext).sizeMayVary().returns("v\n2\n4\n");
                }
                execute("DROP TABLE subquery_main");
                execute("DROP TABLE subquery_keys");
            }
        });
    }

    @Test
    public void testLatestBySymbolCombinationsAgainstGenericKeys() throws Exception {
        assertMemoryLeak(() -> {
            sqlExecutionContext.changePageFrameSizes(1, 37);
            try {
                for (int width : new int[]{2, 3, 4, 8}) {
                    StringBuilder columns = new StringBuilder();
                    StringBuilder keys = new StringBuilder();
                    StringBuilder stringColumns = new StringBuilder();
                    for (int i = 0; i < width; i++) {
                        columns.append(", (CASE WHEN x % 13 = 0 THEN NULL ELSE (x % ").append(i + 3)
                                .append(")::STRING END)::SYMBOL s").append(i);
                        if (i > 0) {
                            keys.append(',');
                        }
                        keys.append('s').append(i);
                        stringColumns.append(", s").append(i).append("::STRING s").append(i);
                    }
                    execute("CREATE TABLE tuple_test AS (SELECT x id, (x / 3 * 1_000_000)::" + timestampType.getTypeName()
                            + " ts" + columns + " FROM long_sequence(2000)) TIMESTAMP(ts) PARTITION BY DAY");
                    for (String predicate : new String[]{"", " WHERE id > 50 AND id < 1950"}) {
                        String actual = "SELECT id FROM tuple_test" + predicate + " LATEST ON ts PARTITION BY " + keys + " ORDER BY id";
                        String reference = "SELECT id FROM (SELECT id, ts" + stringColumns + " FROM tuple_test)"
                                + predicate + " LATEST ON ts PARTITION BY " + keys + " ORDER BY id";
                        assertSqlCursors(reference, actual);
                    }
                    execute("DROP TABLE tuple_test");
                }
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testLatestByOrSkipsOlderPartitions() throws Exception {
        assertMemoryLeak(() -> {
            ff = failOpenForPartition("2024-01-01");
            for (String index : new String[]{"", " INDEX", " INDEX TYPE POSTING"}) {
                execute("CREATE TABLE direct_or (s SYMBOL" + index + ", v DOUBLE, ts "
                        + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY");
                execute("""
                        INSERT INTO direct_or VALUES
                        ('other', 1, '2024-01-01'),
                        ('a', 10, '2024-01-02'),
                        ('b', 20, '2024-01-02'),
                        ('a', -1, '2024-01-02')
                        """);
                assertQuery("SELECT v FROM direct_or WHERE (s = 'a' OR 'b' = s OR s = 'a' OR s = 'missing')"
                        + " AND v > 0 LATEST ON ts PARTITION BY s")
                        .withPlanContaining(index.isEmpty() ? "includedSymbols:" : "Index backward scan")
                        .withBatchPlanContaining("Latest By", index.isEmpty() ? "filter: s IN ('a', 'b', 'missing')" : "keys: s IN ('a', 'b', 'missing')")
                        .sizeMayVary().returns("v\n10.0\n20.0\n");
                execute("DROP TABLE direct_or");
            }
        });
    }

    @Test
    public void testLatestByOrOnTextKeysStaysFilter() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE text_or (s STRING, vc VARCHAR, y SYMBOL INDEX, v DOUBLE, ts "
                    + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO text_or VALUES
                    ('ab', 'ab', 'ab', 1, '2024-01-01T00:00:00Z'),
                    ('cd', 'cd', 'cd', 2, '2024-01-01T01:00:00Z'),
                    (NULL, NULL, NULL, 3, '2024-01-02T00:00:00Z'),
                    ('ab', 'ab', 'ab', 4, '2024-01-02T01:00:00Z'),
                    ('ef', 'ef', 'ef', 5, '2024-01-03T00:00:00Z')
                    """);
            for (String key : new String[]{"s", "vc"}) {
                assertQuery("SELECT v FROM text_or WHERE " + key + " = 'ab' OR " + key + " = 'cd' LATEST ON ts PARTITION BY " + key)
                        .noLeakCheck().withPlanContaining("LatestByAllFiltered", "filter: (" + key + "='ab' or " + key + "='cd')")
                        .withBatchPlanContaining("Latest By", "Table Scan", "filter: " + key + " IN ('ab', 'cd')")
                        .sizeMayVary().returns("v\n2.0\n4.0\n");
                assertQuery("SELECT v FROM text_or WHERE " + key + " = 'ab' OR " + key + " = NULL LATEST ON ts PARTITION BY " + key)
                        .noLeakCheck().withPlanContaining("LatestByAllFiltered", "filter: (" + key + "='ab' or " + key + " is null)")
                        .withBatchPlanContaining("Latest By", "Table Scan", "filter: " + key + " IN ('ab', null)")
                        .sizeMayVary().returns("v\n3.0\n4.0\n");
            }
            assertQuery("SELECT v FROM text_or WHERE y = 'ab' OR y = 'cd' LATEST ON ts PARTITION BY y")
                    .noLeakCheck().withPlanContaining("Index backward scan on: y", "symbolFilter: y in ['ab','cd']")
                    .withBatchPlanContaining("Latest By", "Index Scan", "keys: y IN ('ab', 'cd')")
                    .sizeMayVary().returns("v\n2.0\n4.0\n");
            assertQuery("SELECT v FROM text_or WHERE y = 'ab' OR y = NULL LATEST ON ts PARTITION BY y")
                    .noLeakCheck().withPlanContaining("Index backward scan on: y", "symbolFilter: y in ['ab',null]")
                    .withBatchPlanContaining("Latest By", "Index Scan", "keys: y IN ('ab', null)")
                    .sizeMayVary().returns("v\n3.0\n4.0\n");
        });
    }

    @Test
    public void testLatestByOrPreservesPredicateScope() throws Exception {
        assertMemoryLeak(() -> {
            createLatestKeyFixture("direct_or", "");
            assertQuery("SELECT v FROM direct_or WHERE (s = 'a' OR s = 'b') AND v < 11 LATEST ON ts PARTITION BY s")
                    .withPlanContaining("includedSymbols:")
                    .withBatchPlanContaining("Latest By", "filter: s IN ('a', 'b')", "filter: s IN ('a', 'b') AND v < 11")
                    .sizeMayVary().returns("v\n2.0\n10.0\n");
            assertQuery("SELECT v FROM direct_or WHERE s = 'a' OR v = 20 LATEST ON ts PARTITION BY s")
                    .sizeMayVary().returns("v\n11.0\n20.0\n");
            assertQuery("SELECT v FROM direct_or WHERE NOT (s = 'a' OR s = 'b') LATEST ON ts PARTITION BY s")
                    .sizeMayVary().returns("v\n31.0\n40.0\n99.0\n");
        });
    }

    @Test
    public void testLatestByOrAcrossColumnsStaysFilter() throws Exception {
        assertMemoryLeak(() -> {
            final String[] predicates = {
                    "s = 'a' OR t = 'b'",
                    "t = 'b' OR s = 'a'",
                    "s = 'a' OR t = 'b' OR s = 'c'",
                    "s = NULL OR t = 'b'",
            };
            // a key list built from these arms returns v = 4 for 'b'
            final String[] expectedFilterFirst = {
                    "v\n1.0\n2.0\n3.0\n",
                    "v\n1.0\n2.0\n3.0\n",
                    "v\n1.0\n2.0\n3.0\n",
                    "v\n2.0\n3.0\n5.0\n",
            };
            final String[] expectedLatestFirst = {
                    "v\n1.0\n3.0\n",
                    "v\n1.0\n3.0\n",
                    "v\n1.0\n3.0\n",
                    "v\n3.0\n5.0\n",
            };
            for (String index : new String[]{"", " INDEX", " INDEX TYPE POSTING"}) {
                execute("CREATE TABLE mixed_or (s SYMBOL" + index + ", t SYMBOL, v DOUBLE, ts "
                        + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY");
                execute("""
                        INSERT INTO mixed_or VALUES
                        ('a', 'x', 1, '2024-01-01T00:00:00Z'),
                        ('b', 'b', 2, '2024-01-01T01:00:00Z'),
                        ('c', 'b', 3, '2024-01-02T00:00:00Z'),
                        ('b', 'y', 4, '2024-01-02T01:00:00Z'),
                        (NULL, 'z', 5, '2024-01-03T00:00:00Z')
                        """);
                for (int i = 0; i < predicates.length; i++) {
                    assertQuery("SELECT v FROM mixed_or WHERE " + predicates[i] + " LATEST ON ts PARTITION BY s")
                            .withPlanContaining("filter: (")
                            .withPlanNotContaining("includedSymbols:", "symbolFilter:")
                            .withBatchPlanContaining("Latest By", "Table Scan", "OR", "t = 'b'")
                            .withBatchPlanNotContaining("Filter")
                            .sizeMayVary().returns(expectedFilterFirst[i]);
                    assertQuery("SELECT v FROM (SELECT s, t, v FROM mixed_or LATEST ON ts PARTITION BY s) WHERE " + predicates[i])
                            .withPlanContaining("Filter filter: (")
                            .withPlanNotContaining("includedSymbols:", "symbolFilter:")
                            .withBatchPlanContaining("Filter", "Latest By", "OR", "t = 'b'")
                            .sizeMayVary().returns(expectedLatestFirst[i]);
                }
                execute("DROP TABLE mixed_or");
            }
        });
    }

    @Test
    public void testLatestKeyPushdownOrPlan() throws Exception {
        assertMemoryLeak(() -> {
            createLatestKeyFixture("plain", "");
            createLatestKeyFixture("indexed", " INDEX");
            assertLatestKeyPair("plain", "s = 'a' OR s = 'b'", "s IN ('a', 'b')", "v\n11.0\n20.0\n");
            assertLatestKeyPair("indexed", "s = 'a' OR s = 'b'", "s IN ('a', 'b')", "v\n11.0\n20.0\n");
        });
    }

    @Test
    public void testLatestKeyPushdownPreservesSharedDeclaredExpressions() throws Exception {
        assertMemoryLeak(() -> {
            for (int index = 0; index < 2; index++) {
                String table = "declared_" + index;
                createLatestKeyFixture(table, index == 1 ? " INDEX" : "");
                String singleKeyPlan = index == 1 ? "Index backward scan" : "symbolFilter:";
                String listPlan = index == 1 ? "symbolFilter:" : "includedSymbols:";
                String batchSingleKey = index == 1 ? "keys: s = 'a'" : "filter: s IN ('a')";
                String batchListKey = index == 1 ? "keys: s IN ('a', 'b')" : "filter: s IN ('a', 'b')";

                assertQuery(("""
                        DECLARE @p := (k = 'a')
                        SELECT v FROM (SELECT s AS k, v FROM %s LATEST ON ts PARTITION BY s)
                        WHERE @p AND @p
                        """).formatted(table)).withPlanContaining(singleKeyPlan)
                        .withBatchPlanContaining("Latest By", batchSingleKey)
                        .sizeMayVary().returns("v\n11.0\n");
                assertQuery(("""
                        DECLARE @p := (k = 'a' OR k = 'b')
                        SELECT v FROM (SELECT s AS k, v FROM %s LATEST ON ts PARTITION BY s)
                        WHERE @p AND @p
                        """).formatted(table)).withPlanContaining(listPlan)
                        .withBatchPlanContaining("Latest By", batchListKey)
                        .sizeMayVary().returns("v\n11.0\n20.0\n");
                assertQuery(("""
                        DECLARE @key := k
                        SELECT v FROM (SELECT s AS k, v FROM %s LATEST ON ts PARTITION BY s)
                        WHERE @key = 'a' AND 'a' = @key
                        """).formatted(table)).withPlanContaining(singleKeyPlan)
                        .withBatchPlanContaining("Latest By", batchSingleKey)
                        .sizeMayVary().returns("v\n11.0\n");
            }
        });
    }

    @Test
    public void testLatestKeyPushdownWithinFallback() throws Exception {
        assertLatestKeyWithinFallback(false);
    }

    @Test
    public void testLatestKeyPushdownWithinOptimisedFallback() throws Exception {
        assertLatestKeyWithinFallback(true);
    }

    @Test
    public void testLatestByAllFilteredReentrant() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "create table zyzy as (\n" +
                            "  select \n" +
                            "  timestamp_sequence(1,1000)::" + timestampType.getTypeName() + " ts,\n" +
                            "  rnd_int(0,5,0) a,\n" +
                            "  rnd_int(0,5,0) b,\n" +
                            "  rnd_int(0,5,0) c,\n" +
                            "  rnd_int(0,5,0) x,\n" +
                            "  rnd_int(0,5,0) y,\n" +
                            "  rnd_int(0,5,0) z,\n" +
                            "  from long_sequence(100)\n" +
                            ") timestamp(ts);\n"
            );
            assertQuery("select a+b*c x, sum(z)+25 ohoh from zyzy where a in (x,y) and b = 3 latest on ts partition by x order by x;")
                    .expectSize()
                    .returns("""
                            x\tohoh
                            7\t25
                            9\t29
                            15\t29
                            17\t26
                            """);
        });
    }

    @Test
    public void testLatestByAllFilteredResolvesSymbol() throws Exception {
        executeWithRewriteTimestamp(
                """
                        CREATE TABLE history_P4v (
                          devid SYMBOL,
                          address SHORT,
                          value SHORT,
                          value_decimal BYTE,
                          created_at DATE,
                          ts #TIMESTAMP
                        ) timestamp(ts) PARTITION BY DAY;""",
                timestampType.getTypeName()
        );

        assertQuery("""
                SELECT * FROM history_P4v
                WHERE
                  devid = 'LLLAHFZHYA'
                LATEST ON ts PARTITION BY address""")
                .timestamp("ts")
                .returns("devid\taddress\tvalue\tvalue_decimal\tcreated_at\tts\n");
    }

    @Test
    public void testLatestByAllIndexedIndexReaderGetsReloaded() throws Exception {
        final int iterations = 100;
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("""
                            CREATE TABLE e (\s
                              ts #TIMESTAMP,\s
                              sym SYMBOL CAPACITY 32768 INDEX CAPACITY 4\s
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    timestampType.getTypeName()
            );
            executeWithRewriteTimestamp("""
                            CREATE TABLE p (\s
                              ts #TIMESTAMP,\s
                              sym SYMBOL CAPACITY 32768 CACHE INDEX CAPACITY 4,\s
                              lon FLOAT,\s
                              lat FLOAT,\s
                              g3 geohash(3c)\s
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    timestampType.getTypeName()
            );

            long timestamp = 1625853700000000L;
            for (int i = 0; i < iterations; i++) {
                LOG.info().$("Iteration: ").$(i).$();

                execute("INSERT INTO e VALUES(CAST(" + timestamp + " as TIMESTAMP), '42')");
                execute("INSERT INTO p VALUES(CAST(" + timestamp + " as TIMESTAMP), '42', 142.31, 42.31, #xpt)");

                String query = "SELECT count() FROM \n" +
                        "( \n" +
                        "  ( \n" +
                        "    SELECT ts ts_p, sym, lon, lat, g3 \n" +
                        "    FROM p \n" +
                        "    WHERE ts >= cast(" + timestamp + " AS timestamp) \n" +
                        "      AND g3 within(#xpk, #xpm, #xps, #xpt) \n" +
                        "    LATEST ON ts PARTITION BY sym \n" +
                        "  ) \n" +
                        "  WHERE lon >= 142.0 AND lon <= 143.0 \n" +
                        "    AND lat >= 42.0 AND lat <= 43.0 \n" +
                        ") \n" +
                        "JOIN \n" +
                        "( \n" +
                        "  SELECT ts ts_e, sym \n" +
                        "  FROM e \n" +
                        "  WHERE ts >= cast(" + timestamp + " AS timestamp) \n" +
                        "  LATEST ON ts PARTITION BY sym \n" +
                        ") \n" +
                        "ON (sym)";
                assertQuery(query)
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                count
                                1
                                """);

                timestamp += 10000L;
            }
        });
    }

    @Test
    public void testLatestByAllIndexedNullIntervalBelowColumnTop() throws Exception {
        // The interval ends below the column top, so the frame's index row hi must clamp
        // NULL's latest implicit row; the directory-wide top would answer a row past the interval.
        configOverrideUseWithinLatestByOptimisation();
        assertMemoryLeak(() -> {
            for (String table : new String[]{"indexed", "plain"}) {
                execute("CREATE TABLE " + table + " (ts " + timestampType.getTypeName() + ", price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
                execute("INSERT INTO " + table + " SELECT timestamp_sequence('2020-01-01', 60 * 1_000_000L), x * 1.0 FROM long_sequence(100)");
                execute("ALTER TABLE " + table + " ADD COLUMN s SYMBOL" + (table.equals("indexed") ? " INDEX" : ""));
                execute("INSERT INTO " + table + " VALUES ('2020-01-01T02:00:00', 500.0, 'A')");
            }
            final String query = "SELECT s, ts, price FROM %s WHERE ts < '2020-01-01T00:50' LATEST ON ts PARTITION BY s ORDER BY s";
            final String expected = "s\tts\tprice\n" +
                    "\t2020-01-01T00:49:00.000000" + getTimestampSuffix(timestampType.getTypeName()) + "\t50.0\n";
            assertQuery(String.format(query, "plain")).expectSize().returns(expected);
            assertQuery(String.format(query, "indexed"))
                    .expectSize()
                    .withPlanContaining("LatestByAllIndexed")
                    .withBatchPlanContaining("Latest By", "Index Scan", "intervals:")
                    .returns(expected);
        });
    }

    @Test
    public void testLatestByAllIndexedNullPageFramesBelowColumnTop() throws Exception {
        // Without an interval the backward frames are contiguous, so the first frame at or below the
        // column top holds NULL's latest implicit row and the frame clamp must leave it unchanged.
        assertMemoryLeak(() -> {
            sqlExecutionContext.changePageFrameSizes(10, 10);
            try {
                execute("CREATE TABLE indexed (ts " + timestampType.getTypeName() + ", price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
                execute("INSERT INTO indexed SELECT timestamp_sequence('2020-01-01', 60 * 1_000_000L), x * 1.0 FROM long_sequence(100)");
                execute("ALTER TABLE indexed ADD COLUMN s SYMBOL INDEX");
                execute("INSERT INTO indexed SELECT timestamp_sequence('2020-01-01T02:00', 60 * 1_000_000L), 500.0 + x, 'A' FROM long_sequence(35)");
                final String suffix = getTimestampSuffix(timestampType.getTypeName());
                assertQuery("SELECT s, ts, price FROM indexed LATEST ON ts PARTITION BY s ORDER BY s")
                        .expectSize()
                        .withPlanContaining("LatestByAllIndexed")
                        .withBatchPlanContaining("Latest By", "Index Scan")
                        .returns("s\tts\tprice\n" +
                                "\t2020-01-01T01:39:00.000000" + suffix + "\t100.0\n" +
                                "A\t2020-01-01T02:34:00.000000" + suffix + "\t535.0\n");
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testLatestByAllIndexedWithPrefixes() throws Exception {
        configOverrideUseWithinLatestByOptimisation();

        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    """
                            create table pos_test
                            (\s
                              ts #TIMESTAMP,
                              device_id symbol index,
                              g8c geohash(8c)
                            ) timestamp(ts) partition by day;""",
                    timestampType.getTypeName()
            );

            execute(
                    "insert into pos_test values " +
                            "('2021-09-02T00:00:00.000000', 'device_1', #46swgj10)," +
                            "('2021-09-02T00:00:00.000001', 'device_2', #46swgj10)," +
                            "('2021-09-02T00:00:00.000002', 'device_1', #46swgj12)"
            );

            String query = """
                    SELECT *
                    FROM pos_test
                    WHERE g8c within(#46swgj10)
                    and ts in '2021-09-02'
                    LATEST ON ts\s
                    PARTITION BY device_id""";

            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ------------------------------------------
                            | Id | Operation    | Table    | Workers |
                            ------------------------------------------
                            |* 0 | Latest By    |          |       1 |
                            |* 1 | └─Index Scan | pos_test |       1 |
                            ------------------------------------------
                            
                              0 - keys: [device_id]
                                  timestamp: ts
                                  filter: within(g8c, GEOHASH(8c) constant)
                              1 - intervals: ts in [2021-09-02, 2021-09-03)
                                  order: ts desc
                            
                            Note
                              - output ordered by ts
                            """)
                    .assertsPlan("LatestByAllIndexed\n" +
                            "    Async index backward scan on: device_id workers: 2\n" +
                            "      filter: g8c within(\"0010000110110001110001111100010000100000\")\n" +
                            "    Interval backward scan on: pos_test\n" +
                            (timestampType == TestTimestampType.MICRO ?
                                    "      intervals: [(\"2021-09-02T00:00:00.000000Z\",\"2021-09-02T23:59:59.999999Z\")]\n" :
                                    "      intervals: [(\"2021-09-02T00:00:00.000000000Z\",\"2021-09-02T23:59:59.999999999Z\")]\n"));

            // prefix filter is applied AFTER latest on
            assertQuery(query)
                    .timestamp("ts")
                    .expectSize()
                    .returns("ts\tdevice_id\tg8c\n" +
                            "2021-09-02T00:00:00.000001" + getTimestampSuffix(timestampType.getTypeName()) + "\tdevice_2\t46swgj10\n");
        });
        // EXPLAIN leaves WITHIN prefixes in the pooled generator. Later tests disable the
        // setting, so discard these compilers before they can reuse that scratch state.
        engine.getSqlCompilerPool().releaseAll();
    }

    @Test
    public void testLatestByWithinOutsideIndexedScan() throws Exception {
        configOverrideUseWithinLatestByOptimisation();

        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    """
                            CREATE TABLE pos (
                              id INT,
                              s SYMBOL INDEX,
                              p SYMBOL INDEX TYPE POSTING,
                              g GEOHASH(4c),
                              ts #TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    timestampType.getTypeName()
            );
            execute("""
                    INSERT INTO pos VALUES
                      (1, 'a', 'a', #dr5r, '2021-09-02T00:00:00.000000Z'),
                      (2, 'b', 'b', #dr5x, '2021-09-02T00:00:01.000000Z'),
                      (3, 'a', 'a', #u33d, '2021-09-02T00:00:02.000000Z')""");

            // The indexed scan applies the prefixes to the latest row of each key.
            assertQuery("SELECT id FROM pos WHERE g within(#dr5) LATEST ON ts PARTITION BY s")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("LatestByAllIndexed")
                    .withBatchPlanContaining("Latest By", "Index Scan", "within(g, GEOHASH(3c) constant)")
                    .returns("""
                            id
                            2
                            """);
            // Every other LATEST BY factory filters the rows before picking the latest row of each key.
            assertQuery("SELECT id FROM pos WHERE g within(#dr5) AND id > 0 LATEST ON ts PARTITION BY s")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("filter: (g in [\"011001011100101\"] and 0<id)")
                    .withBatchPlanContaining("Latest By", "Table Scan", "filter: within(g, GEOHASH(3c) constant) AND id > 0")
                    .returns("""
                            id
                            1
                            2
                            """);
            assertQuery("SELECT id FROM pos WHERE g within(#dr5) AND s = 'a' LATEST ON ts PARTITION BY s")
                    .noLeakCheck()
                    .withPlanContaining("filter: g in [\"011001011100101\"]")
                    .withBatchPlanContaining("Latest By", "Index Scan", "keys: s = 'a'", "filter: within(g, GEOHASH(3c) constant)")
                    .returns("""
                            id
                            1
                            """);
            assertQuery("SELECT id FROM pos WHERE g within(#dr5) AND s IN ('a', 'b') LATEST ON ts PARTITION BY s")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("filter: g in [\"011001011100101\"]")
                    .withBatchPlanContaining("Latest By", "Index Scan", "keys: s IN ('a', 'b')", "filter: within(g, GEOHASH(3c) constant)")
                    .returns("""
                            id
                            1
                            2
                            """);
            assertQuery("SELECT /*+ no_index */ id FROM pos WHERE g within(#dr5) LATEST ON ts PARTITION BY s")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("filter: g in [\"011001011100101\"]")
                    .withBatchPlanContaining("Latest By", "Table Scan", "filter: within(g, GEOHASH(3c) constant)")
                    .returns("""
                            id
                            1
                            2
                            """);
            assertQuery("SELECT id FROM pos WHERE g within(#dr5) LATEST ON ts PARTITION BY s, s")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("filter: g in [\"011001011100101\"]")
                    .withBatchPlanContaining("Latest By", "Table Scan", "filter: within(g, GEOHASH(3c) constant)")
                    .returns("""
                            id
                            1
                            2
                            """);
            assertQuery("SELECT id FROM pos WHERE g within(#dr5) LATEST ON ts PARTITION BY p")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("filter: g in [\"011001011100101\"]")
                    .withBatchPlanContaining("Latest By", "Table Scan", "filter: within(g, GEOHASH(3c) constant)")
                    .returns("""
                            id
                            1
                            2
                            """);
            final String narrowed = "SELECT id FROM (SELECT id, s, ts, g::GEOHASH(3c) g3 FROM pos) WHERE g3 within(#dr5) LATEST ON ts PARTITION BY s";
            assertQuery(narrowed)
                    .noLeakCheck()
                    .expectSize()
                    .withPlanNotContaining("LatestByAllIndexed")
                    .withBatchPlanContaining("Latest By", "Table Scan", "filter: within(g::GEOHASH(3c), GEOHASH(3c) constant)")
                    .withBatchPlanNotContaining("Index Scan")
                    .returns("""
                            id
                            1
                            2
                            """);
            assertSqlCursors("SELECT id FROM (SELECT id, ts, row_number() OVER (PARTITION BY s ORDER BY ts DESC) rn FROM pos WHERE g within(#dr5)) "
                    + "WHERE rn = 1 ORDER BY ts", narrowed);
        });
        engine.getSqlCompilerPool().releaseAll();
    }

    @Test
    public void testLatestByConstantFalseWhere() throws Exception {
        // A LATEST ON whose WHERE the optimiser folds to a compile-time constant-false
        // predicate (a col<col / col>col / ts>ts self-comparison, or an AND of them)
        // used to trip 'assert nested != null' in generateLatestBy (NPE in production).
        // The SQL-correct answer is an empty result set, the same as any query over a
        // constant-false filter. See also testLatestByConstantFalseWhereBindMatches below.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE t AS (\n" +
                            "  SELECT\n" +
                            "    timestamp_sequence(1, 1000)::#TIMESTAMP ts,\n" +
                            "    rnd_double() c2,\n" +
                            "    rnd_symbol('a','b','c') c3\n" +
                            "  FROM long_sequence(100)\n" +
                            ") TIMESTAMP(ts);\n",
                    timestampType.getTypeName()
            );

            final String empty = "ts\tc2\tc3\n";
            // self-comparison on a non-key column
            assertQuery("SELECT * FROM t WHERE c2 < c2 LATEST ON ts PARTITION BY c3").noLeakCheck().timestamp("ts").returns(empty);
            assertQuery("SELECT * FROM t WHERE c2 > c2 LATEST ON ts PARTITION BY c3").noLeakCheck().timestamp("ts").returns(empty);
            // self-comparison on the designated timestamp
            assertQuery("SELECT * FROM t WHERE ts > ts LATEST ON ts PARTITION BY c3").noLeakCheck().timestamp("ts").returns(empty);
            // self-comparison on the partition key
            assertQuery("SELECT * FROM t WHERE c3 != c3 LATEST ON ts PARTITION BY c3").noLeakCheck().timestamp("ts").returns(empty);
            // AND of self-comparisons
            assertQuery("SELECT * FROM t WHERE c2 < c2 AND ts > ts LATEST ON ts PARTITION BY c3").noLeakCheck().timestamp("ts").returns(empty);
            // a folded literal-only constant-false term
            assertQuery("SELECT * FROM t WHERE 1 > 2 LATEST ON ts PARTITION BY c3").noLeakCheck().timestamp("ts").returns(empty);
            // with ORDER BY and LIMIT riding along (the fuzzer shapes)
            assertQuery("SELECT * FROM t WHERE c2 < c2 LATEST ON ts PARTITION BY c3 ORDER BY ts ASC").noLeakCheck().timestamp("ts").returns(empty);
            assertQuery("SELECT * FROM t WHERE c2 < c2 LATEST ON ts PARTITION BY c3 LIMIT 10").noLeakCheck().timestamp("ts").returns(empty);
        });
    }

    @Test
    public void testLatestByConstantFalseWhereBindMatches() throws Exception {
        // The runtime-constant bind variant of the same predicate is a runtime no-op (it
        // does not fold), so it always compiled; cross-check that the folded literal form
        // now matches it, both empty.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE t AS (\n" +
                            "  SELECT\n" +
                            "    timestamp_sequence(1, 1000)::#TIMESTAMP ts,\n" +
                            "    rnd_double() c2,\n" +
                            "    rnd_symbol('a','b','c') c3\n" +
                            "  FROM long_sequence(100)\n" +
                            ") TIMESTAMP(ts);\n",
                    timestampType.getTypeName()
            );

            bindVariableService.clear();
            bindVariableService.setBoolean("b0", false);
            // a boolean bind variable is a runtime constant; it does not fold, so it takes
            // the ScanFactoryGenerator.generateLatestBy path (which already clears latestBy on a
            // constant-false runtime filter). It must agree with the folded literal form.
            assertQuery("SELECT * FROM t WHERE :b0 LATEST ON ts PARTITION BY c3")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("ts\tc2\tc3\n");
        });
    }

    @Test
    public void testLatestByDoesNotNeedFullScan() throws Exception {
        assertMemoryLeak(() -> {
            ff = new TestFilesFacadeImpl() {
                @Override
                public long openRO(LPSZ name) {
                    // Query should not scan the first partition
                    // all the latest values are in the second, third partition
                    if (Utf8s.containsAscii(name, "1970-01-01")) {
                        return -1;
                    }
                    return TestFilesFacadeImpl.INSTANCE.openRO(name);
                }
            };
            execute("create table t as (" +
                    "select rnd_symbol('a', 'b') s, timestamp_sequence(0, 60*60*1000*1000L)::" + timestampType.getTypeName() + " ts from long_sequence(49)" +
                    ") timestamp(ts) partition by DAY");

            String suffix = getTimestampSuffix(timestampType.getTypeName());
            assertQuery("select ts, s from t " +
                    "where s in ('a', 'b') " +
                    "latest on ts partition by s")
                    .timestamp("ts")
                    .expectSize()
                    .returns("ts\ts\n" +
                            "1970-01-02T23:00:00.000000" + suffix + "\ta\n" +
                            "1970-01-03T00:00:00.000000" + suffix + "\tb\n");
        });
    }

    @Test
    public void testLatestByIndexedSkipsOlderIndexes() throws Exception {
        assertMemoryLeak(() -> {
            ff = new TestFilesFacadeImpl() {
                @Override
                public long openRO(LPSZ name) {
                    // The newer partitions hold every key, including NULL,
                    // so the query must not open the first partition's index.
                    if (Utf8s.containsAscii(name, "1970-01-01")
                            && (Utf8s.endsWithAscii(name, ".k") || Utf8s.endsWithAscii(name, ".v"))) {
                        return -1;
                    }
                    return TestFilesFacadeImpl.INSTANCE.openRO(name);
                }
            };

            execute("CREATE TABLE t AS (" +
                    "SELECT " +
                    "x, " +
                    "rnd_symbol('a', 'b', null) s, " +
                    "timestamp_sequence(0, 60*60*1000*1000L)::" + timestampType.getTypeName() + " ts " +
                    "FROM long_sequence(49)" +
                    "), INDEX(s) TIMESTAMP(ts) PARTITION BY DAY");

            String suffix = getTimestampSuffix(timestampType.getTypeName());
            assertQuery("SELECT ts, x, s FROM t LATEST ON ts PARTITION BY s")
                    .timestamp("ts")
                    .expectSize()
                    .withPlanContaining("Async index backward scan on: s")
                    .withBatchPlanContaining("Latest By", "Index Scan", "order: ts desc")
                    .returns("ts\tx\ts\n" +
                            "1970-01-02T22:00:00.000000" + suffix + "\t47\tb\n" +
                            "1970-01-02T23:00:00.000000" + suffix + "\t48\ta\n" +
                            "1970-01-03T00:00:00.000000" + suffix + "\t49\t\n");
        });
    }

    @Test
    public void testLatestByIndexedSymbolFilterNotDropped() throws Exception {
        // A WHERE predicate over an INDEXED SYMBOL combined with LATEST ON ... PARTITION BY
        // a non-symbol key used to be silently dropped. SymbolKeyExtractor extracted the
        // indexed-symbol predicate into a key-column intrinsic (expecting an index scan to
        // serve it), but the LatestByAllFiltered path - chosen because the partition key is
        // not a symbol - ignores that intrinsic and applies only the residual filter, which
        // was then empty. The indexed table enumerated rows the WHERE should have removed and
        // diverged from its non-indexed sibling. Cross-check the two and pin the SQL-correct
        // answer for several predicate shapes and both index families.
        assertMemoryLeak(() -> {
            for (String indexDdl : new String[]{"INDEX", "INDEX TYPE POSTING"}) {
                execute("DROP TABLE IF EXISTS t_idx;");
                execute("DROP TABLE IF EXISTS t_plain;");
                for (String name : new String[]{"t_idx", "t_plain"}) {
                    String symDecl = "t_idx".equals(name) ? "sym SYMBOL " + indexDdl : "sym SYMBOL";
                    executeWithRewriteTimestamp(
                            "CREATE TABLE " + name + " (ts #TIMESTAMP, " + symDecl + ", c1 DOUBLE)" +
                                    " TIMESTAMP(ts) PARTITION BY DAY;",
                            timestampType.getTypeName()
                    );
                    // partition 1.0 has both rows non-null (latest unaffected by filter),
                    // partition 2.0 has a NULL latest row (filter must skip back one row),
                    // partition 3.0 is entirely NULL (filter must drop the whole partition).
                    executeWithRewriteTimestamp(
                            "INSERT INTO " + name + " VALUES " +
                                    "(1::#TIMESTAMP, 'a', 1.0)," +
                                    "(2::#TIMESTAMP, 'b', 1.0)," +
                                    "(3::#TIMESTAMP, 'c', 2.0)," +
                                    "(4::#TIMESTAMP, null, 2.0)," +
                                    "(5::#TIMESTAMP, null, 3.0)," +
                                    "(6::#TIMESTAMP, null, 3.0);",
                            timestampType.getTypeName()
                    );
                }

                for (String pred : new String[]{
                        "sym IS NOT NULL",
                        "sym = 'c'",
                        "sym IN ('a', 'b')",
                        "sym != 'b'",
                        "sym NOT IN ('a')",
                }) {
                    String suffix = " WHERE " + pred + " LATEST ON ts PARTITION BY c1 ORDER BY c1, sym";
                    try {
                        assertSqlCursors(
                                "SELECT sym, c1 FROM t_plain" + suffix,
                                "SELECT sym, c1 FROM t_idx" + suffix
                        );
                    } catch (AssertionError e) {
                        throw new AssertionError("predicate=[" + pred + "] index=[" + indexDdl + "]", e);
                    }
                }

                // The indexed table must compute the same latest-by rows as the full scan does;
                // pin the canonical answers (no timestamp in the projection, so format-independent).
                assertQuery("SELECT sym, c1 FROM t_idx WHERE sym IS NOT NULL LATEST ON ts PARTITION BY c1 ORDER BY c1, sym")
                        .expectSize()
                        .returns("sym\tc1\nb\t1.0\nc\t2.0\n");
                assertQuery("SELECT sym, c1 FROM t_idx WHERE sym = 'c' LATEST ON ts PARTITION BY c1 ORDER BY c1, sym")
                        .expectSize()
                        .returns("sym\tc1\nc\t2.0\n");
                assertQuery("SELECT sym, c1 FROM t_idx WHERE sym IN ('a', 'b') LATEST ON ts PARTITION BY c1 ORDER BY c1, sym")
                        .expectSize()
                        .returns("sym\tc1\nb\t1.0\n");
                assertQuery("SELECT sym, c1 FROM t_idx WHERE sym != 'b' LATEST ON ts PARTITION BY c1 ORDER BY c1, sym")
                        .expectSize()
                        .returns("sym\tc1\na\t1.0\n\t2.0\n\t3.0\n");
                assertQuery("SELECT sym, c1 FROM t_idx WHERE sym NOT IN ('a') LATEST ON ts PARTITION BY c1 ORDER BY c1, sym")
                        .expectSize()
                        .returns("sym\tc1\nb\t1.0\n\t2.0\n\t3.0\n");
            }
        });
    }

    @Test
    public void testLatestByInsertNullSymbols() throws Exception {
        assertMemoryLeak(() -> {
            Assume.assumeTrue(ColumnType.isTimestampMicro(timestampType.getTimestampType()));
            execute("create table t (ts timestamp, s symbol, s2 symbol) timestamp (ts) partition by month");
            execute("insert into t(ts) values ('2025-01-01'),('2025-01-02'),('2025-01-03')");
            execute("insert into t values ('2025-01-04', 'symSA', 'symS2A')");
            assertQuery("select ts, s2, s from t " +
                    "latest on ts partition by s, s2")
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\ts2\ts
                            2025-01-03T00:00:00.000000Z\t\t
                            2025-01-04T00:00:00.000000Z\tsymS2A\tsymSA
                            """);
        });
    }

    @Test
    public void testLatestByInsertNullSymbolsOnWal() throws Exception {
        assertMemoryLeak(() -> {
            Assume.assumeTrue(ColumnType.isTimestampMicro(timestampType.getTimestampType()));
            execute("create table t (ts timestamp, s symbol, s2 symbol) timestamp (ts) partition by month wal");
            execute("insert into t(ts) values ('2025-01-01'),('2025-01-02'),('2025-01-03')");
            execute("insert into t values ('2025-01-04', 'symSA', 'symS2A')");
            drainWalQueue();
            assertQuery("select ts, s2, s from t " +
                    "latest on ts partition by s, s2")
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\ts2\ts
                            2025-01-03T00:00:00.000000Z\t\t
                            2025-01-04T00:00:00.000000Z\tsymS2A\tsymSA
                            """);
        });
    }

    @Test
    public void testLatestByIndexedSubQuerySameResultAsSameLevel() throws Exception {
        // Ordinary nested latest-by keeps the light plan. An explicit ORDER BY makes its results
        // comparable to the direct-table path despite their different natural output orders.
        assertMemoryLeak(() -> {
            execute("create table x (a double, b symbol index, k timestamp) timestamp(k) partition by DAY");
            execute("insert into x values (10.0,'CC','1970-01-01T00:00:00.000000Z'),"
                    + "(20.0,'BB','1970-01-02T00:00:00.000000Z'),"
                    + "(30.0,'BB','1970-01-03T00:00:00.000000Z'),"
                    + "(40.0,'CC','1970-01-04T00:00:00.000000Z')");
            // Compare the ordered rows and projection cursor-to-cursor.
            assertSqlCursors(
                    "select a, b, k from x where b in ('BB','CC') and a > 0 latest on k partition by b order by b",
                    "select a, b, k from (x where b in ('BB','CC')) where a > 0 latest on k partition by b order by b"
            );
            // Correct latest-per-key values (dataset arranged so key-order != latest-ts order).
            assertQuery("select b, k, a from (x where b in ('BB','CC')) where a > 0 latest on k partition by b order by b")
                    .noLeakCheck()
                    .expectSize()
                    .returns("b\tk\ta\n"
                            + "BB\t1970-01-03T00:00:00.000000Z\t30.0\n"
                            + "CC\t1970-01-04T00:00:00.000000Z\t40.0\n");
        });
    }

    @Test
    public void testLatestByNonIndexedSubQueryKeepsDesignatedTimestamp() throws Exception {
        // SAMPLE BY written at the same query level preserves the designation over the ordinary plan.
        // The dataset puts key order
        // (x, y) out of step with latest-timestamp order.
        assertMemoryLeak(() -> {
            execute("create table nb (i int, s symbol, ts timestamp) timestamp(ts) partition by DAY");
            execute("insert into nb values (1,'x','2024-01-01T00:00:00.000000Z'),"
                    + "(2,'y','2024-01-02T00:00:00.000000Z'),"
                    + "(3,'x','2024-01-03T00:00:00.000000Z')");
            // Same rows as the equivalent same-level query, compared cursor to cursor.
            assertSqlCursors(
                    "select i, s, ts from nb latest on ts partition by s order by s",
                    "select i, s, ts from (select * from nb) latest on ts partition by s order by s"
            );
            // The designated timestamp survives, so SAMPLE BY above the LATEST ON compiles and reads it.
            assertQuery("select ts, count() c from (select * from nb) latest on ts partition by s sample by 1d")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns("ts\tc\n"
                            + "2024-01-02T00:00:00.000000Z\t1\n"
                            + "2024-01-03T00:00:00.000000Z\t1\n");
        });
    }

    @Test
    public void testLatestByIndexedSubQueryQualifiedFilterStaysCorrect() throws Exception {
        // Qualified predicates at either level keep their alias scope and the ordinary light plan.
        // An index alone must not turn an ordinary sub-query into a direct read.
        assertMemoryLeak(() -> {
            execute("create table tab (v double, sym symbol index, ts timestamp) timestamp(ts) partition by DAY");
            execute("insert into tab values (10.0,'CC','1970-01-01T00:00:00.000000Z'),"
                    + "(20.0,'BB','1970-01-02T00:00:00.000000Z'),"
                    + "(30.0,'BB','1970-01-03T00:00:00.000000Z'),"
                    + "(40.0,'CC','1970-01-04T00:00:00.000000Z')");
            final String expected = "sym\tts\tv\n"
                    + "BB\t1970-01-03T00:00:00.000000Z\t30.0\n"
                    + "CC\t1970-01-04T00:00:00.000000Z\t40.0\n";
            // explicit table alias, alias-qualified predicate (x.v)
            assertQuery("select sym, ts, v from (select * from tab x where x.v > 0) latest on ts partition by sym order by sym")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("LatestBy light")
                    .withBatchPlanContaining("Sort", "Latest By", "Table Scan", "filter: v > 0")
                    .returns(expected);
            // no explicit alias, predicate qualified by the table's own name (tab.v)
            assertQuery("select sym, ts, v from (select * from tab where tab.v > 0) latest on ts partition by sym order by sym")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("LatestBy light")
                    .withBatchPlanContaining("Sort", "Latest By", "Table Scan", "filter: v > 0")
                    .returns(expected);
            // A qualified predicate in the LATEST ON model's own WHERE also keeps the light plan.
            assertQuery("select sym, ts, v from (select * from tab) x where x.v > 0 latest on ts partition by sym order by sym")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("LatestBy light")
                    .withBatchPlanContaining("Sort", "Latest By", "Table Scan", "filter: v > 0")
                    .returns(expected);
            // Byte-identical ordered results to the direct-table query.
            assertSqlCursors(
                    "select sym, ts, v from tab where v > 0 latest on ts partition by sym order by sym",
                    "select sym, ts, v from (select * from tab x where x.v > 0) latest on ts partition by sym order by sym"
            );
        });
    }

    @Test
    public void testLatestByIndexedSubQueryReorderedProjectionKeepsColumnOrder() throws Exception {
        // Ordinary nested reads keep the light plan and the requested projection order, not the
        // table's storage order. Key order (CC, BB) differs from latest-timestamp order.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "create table reord (sym symbol index, v double, ts #TIMESTAMP) timestamp(ts) partition by DAY",
                    timestampType.getTypeName()
            );
            execute("insert into reord values ('CC',10.0,'1970-01-01T00:00:00.000000Z'),"
                    + "('BB',20.0,'1970-01-02T00:00:00.000000Z'),"
                    + "('BB',30.0,'1970-01-03T00:00:00.000000Z'),"
                    + "('CC',40.0,'1970-01-04T00:00:00.000000Z')");
            final String suffix = getTimestampSuffix(timestampType.getTypeName());
            // (v, sym, ts) in, (v, sym, ts) out - not the table's (sym, v, ts)
            assertQuery("select * from (select v, sym, ts from reord) latest on ts partition by sym order by sym")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("LatestBy light")
                    .withBatchPlanContaining("Sort", "Latest By", "Table Scan")
                    .returns("v\tsym\tts\n"
                            + "30.0\tBB\t1970-01-03T00:00:00.000000" + suffix + "\n"
                            + "40.0\tCC\t1970-01-04T00:00:00.000000" + suffix + "\n");
            // an outer projection in a third order, over the reordered sub-query
            assertQuery("select ts, sym, v from (select v, sym, ts from reord) latest on ts partition by sym order by sym")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("LatestBy light")
                    .withBatchPlanContaining("Sort", "Latest By", "Table Scan")
                    .returns("ts\tsym\tv\n"
                            + "1970-01-03T00:00:00.000000" + suffix + "\tBB\t30.0\n"
                            + "1970-01-04T00:00:00.000000" + suffix + "\tCC\t40.0\n");
            // Filtering the sub-query must also preserve the projection order.
            assertQuery("select * from (select v, sym, ts from reord where v > 15.0) latest on ts partition by sym order by sym")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("LatestBy light")
                    .withBatchPlanContaining("Sort", "Latest By", "Table Scan", "filter: v > 15.0")
                    .returns("v\tsym\tts\n"
                            + "30.0\tBB\t1970-01-03T00:00:00.000000" + suffix + "\n"
                            + "40.0\tCC\t1970-01-04T00:00:00.000000" + suffix + "\n");
            // same rows, same column order, same types as the equivalent same-level query
            assertSqlCursors(
                    "select v, sym, ts from reord latest on ts partition by sym order by sym",
                    "select * from (select v, sym, ts from reord) latest on ts partition by sym order by sym"
            );
        });
    }

    @Test
    public void testLatestBySubQueryContradictoryFilterReturnsEmpty() throws Exception {
        // When the WHERE clauses of a LATEST ON query and its sub-query contradict each other, the
        // intrinsic model collapses to FALSE and the table read becomes an empty factory. That factory
        // stands in for the whole LATEST ON, so the latest-by node list must be handed over to it the
        // same way the constant-false-filter branch does; otherwise generateLatestBy() runs on top of a
        // table model that has no nested model and dereferences null.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE w (k SYMBOL INDEX, v DOUBLE, ts #TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY",
                    timestampType.getTypeName()
            );
            execute("INSERT INTO w VALUES ('A',1.0,'1970-01-01T00:00:00.000000Z'),"
                    + "('B',2.0,'1970-01-02T00:00:00.000000Z')");
            final String empty = "k\tv\tts\n";
            // filter split across the two levels
            assertQuery("SELECT * FROM (SELECT * FROM w WHERE k = 'A') WHERE k = 'B' LATEST ON ts PARTITION BY k")
                    .noLeakCheck()
                    .withPlanContaining("Empty table")
                    .withBatchPlanContaining("Latest By", "Empty Scan")
                    .returns(empty);
            // both halves inside the sub-query
            assertQuery("SELECT * FROM (SELECT * FROM w WHERE k = 'A' AND k = 'B') LATEST ON ts PARTITION BY k")
                    .noLeakCheck()
                    .returns(empty);
            // both halves outside the sub-query
            assertQuery("SELECT * FROM (SELECT * FROM w) WHERE k = 'A' AND k = 'B' LATEST ON ts PARTITION BY k")
                    .noLeakCheck()
                    .returns(empty);
            // the same shape spelled as a CTE
            assertQuery("WITH c AS (SELECT * FROM w WHERE k IN ('A','B')) SELECT * FROM c WHERE k = 'C' LATEST ON ts PARTITION BY k")
                    .noLeakCheck()
                    .returns(empty);
            // PARTITION BY a column the contradiction does not mention
            assertQuery("SELECT * FROM (SELECT * FROM w WHERE k = 'A') WHERE k = 'B' LATEST ON ts PARTITION BY v")
                    .noLeakCheck()
                    .returns(empty);
            // the same query written at one level
            assertQuery("SELECT * FROM w WHERE k = 'A' AND k = 'B' LATEST ON ts PARTITION BY k")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns(empty);
        });
    }

    @Test
    public void testLatestByNonSymbolKeyKeepsIndexedSymbolFilter() throws Exception {
        // A LATEST ON whose PARTITION BY key is not a SYMBOL reads the whole table and applies
        // intrinsicModel.filter; it has no key column to seek, so intrinsicModel.keyColumn is ignored.
        // A predicate on an indexed SYMBOL column must therefore stay in the filter - moving it into the
        // key column drops it from the query, and rows the WHERE excludes come back.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE ix (s SYMBOL INDEX, k INT, v DOUBLE, ts #TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY",
                    timestampType.getTypeName()
            );
            execute("""
                    INSERT INTO ix VALUES
                    ('A',1,10.0,'2024-01-01T00:00:00.000000Z'),
                    ('B',1,20.0,'2024-01-01T00:00:01.000000Z'),
                    ('A',2,30.0,'2024-01-01T00:00:02.000000Z'),
                    ('B',2,40.0,'2024-01-01T00:00:03.000000Z')""");
            final String suffix = getTimestampSuffix(timestampType.getTypeName());
            final String latestOfA = "s\tk\tv\tts\n"
                    + "A\t1\t10.0\t2024-01-01T00:00:00.000000" + suffix + "\n"
                    + "A\t2\t30.0\t2024-01-01T00:00:02.000000" + suffix + "\n";
            // matches nothing, so nothing comes back
            assertQuery("SELECT * FROM ix WHERE s = 'ZZZ' LATEST ON ts PARTITION BY k")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("s\tk\tv\tts\n");
            // the latest row per k among the 'A' rows, not the latest row per k overall
            assertQuery("SELECT * FROM ix WHERE s = 'A' LATEST ON ts PARTITION BY k")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns(latestOfA);
            // The ordinary sub-query keeps the light plan and does not advertise timestamp ordering.
            assertQuery("SELECT * FROM (SELECT * FROM ix WHERE s = 'A') LATEST ON ts PARTITION BY k")
                    .noLeakCheck()
                    .expectSize()
                    .returns(latestOfA);
            // IN and != spellings of the same predicate
            assertQuery("SELECT * FROM ix WHERE s IN ('A') LATEST ON ts PARTITION BY k")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns(latestOfA);
            assertQuery("SELECT * FROM ix WHERE s != 'B' LATEST ON ts PARTITION BY k")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns(latestOfA);
            // a second predicate on a non-indexed column, ANDed with the indexed one
            assertQuery("SELECT * FROM ix WHERE s = 'A' AND v > 15.0 LATEST ON ts PARTITION BY k")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("s\tk\tv\tts\n"
                            + "A\t2\t30.0\t2024-01-01T00:00:02.000000" + suffix + "\n");
            // a composite key that includes the indexed symbol keeps the predicate too
            assertQuery("SELECT * FROM ix WHERE s = 'A' LATEST ON ts PARTITION BY s, k")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns(latestOfA);
        });
    }

    @Test
    public void testLatestByLightSubQueryOrderByTimestampNotElided() throws Exception {
        // A LATEST ON ... over a derived sub-query compiles to LatestByLightRecordCursorFactory,
        // which emits one row per partition key in map order, NOT in designated-timestamp order.
        // It must report SCAN_DIRECTION_OTHER so an explicit ORDER BY timestamp is honored with a
        // real sort instead of being elided as already-sorted. Here key-insertion order (A, B) is
        // the reverse of latest-timestamp order, so without the sort the rows come back descending.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (i INT, sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO a VALUES
                    (1, 'A', '2024-01-01T00:00:00.000000Z'),
                    (1, 'B', '2024-01-01T00:00:10.000000Z'),
                    (1, 'B', '2024-01-01T00:00:50.000000Z'),
                    (1, 'A', '2024-01-01T00:01:40.000000Z')
                    """);
            assertQuery("SELECT ts FROM (SELECT ts, sym, i AS i1 FROM a) WHERE i1 > 0 LATEST ON ts PARTITION BY sym ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts
                            2024-01-01T00:00:50.000000Z
                            2024-01-01T00:01:40.000000Z
                            """);
        });
    }

    @Test
    public void testLatestByMultipleChangedColSymbols() throws Exception {
        assertMemoryLeak(() -> {
            Assume.assumeTrue(ColumnType.isTimestampMicro(timestampType.getTimestampType()));
            execute("create table t (ts timestamp, s string, s2 string) timestamp (ts)" +
                    " partition by month"
            );
            execute("insert into t values('2025-01-01', null, null), " +
                    "('2025-01-02', null, null)," +
                    " ('2025-01-03', null, null), " +
                    "('2025-01-04', 'symSA', 'symS2A')");
            execute("alter table t alter column s type symbol");
            execute("alter table t alter column s2 type symbol");
            assertQuery("select ts, s2, s from t " +
                    "latest on ts partition by s, s2")
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\ts2\ts
                            2025-01-03T00:00:00.000000Z\t\t
                            2025-01-04T00:00:00.000000Z\tsymS2A\tsymSA
                            """);
        });
    }

    @Test
    public void testLatestByMultipleColTopSymbols() throws Exception {
        assertMemoryLeak(() -> {
            Assume.assumeTrue(ColumnType.isTimestampMicro(timestampType.getTimestampType()));
            execute("create table t (ts timestamp) timestamp (ts)" +
                    " partition by month"
            );
            execute("insert into t values('2025-01-01'), " +
                    "('2025-01-02')," +
                    " ('2025-01-03'), " +
                    "('2025-01-04')");
            execute("alter table t add column s symbol, s2 symbol");
            execute("insert into t values('2025-01-05', 'symSA', 'symS2A');");
            assertQuery("select ts, s2, s from t " +
                    "latest on ts partition by s, s2")
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\ts2\ts
                            2025-01-04T00:00:00.000000Z\t\t
                            2025-01-05T00:00:00.000000Z\tsymS2A\tsymSA
                            """);
        });
    }

    @Test
    public void testLatestByMultipleSymbolsDoesNotNeedFullScan1() throws Exception {
        assertMemoryLeak(() -> {
            ff = new TestFilesFacadeImpl() {
                @Override
                public long openRO(LPSZ name) {
                    // Query should not scan the first partition
                    // all the latest values are in the second, third partition
                    if (Utf8s.containsAscii(name, "1970-01-01")) {
                        return -1;
                    }
                    return TestFilesFacadeImpl.INSTANCE.openRO(name);
                }
            };
            execute("create table t as (" +
                    "select rnd_symbol('a', 'b') s, rnd_symbol('c', 'd') s2, timestamp_sequence(0, 60*60*1000*1000L)::" + timestampType.getTypeName() + " ts from long_sequence(49)" +
                    ") timestamp(ts) partition by DAY");
            execute("insert into t values ('e', 'f', '1970-01-01T01:01:01.000000Z')");

            String suffix = getTimestampSuffix(timestampType.getTypeName());
            assertQuery("select ts, s2, s from t " +
                    "where s = 'a' and s2 in ('c', 'd') " +
                    "latest on ts partition by s, s2")
                    .timestamp("ts")
                    .expectSize()
                    .returns("ts\ts2\ts\n" +
                            "1970-01-02T18:00:00.000000" + suffix + "\td\ta\n" +
                            "1970-01-02T23:00:00.000000" + suffix + "\tc\ta\n");
        });
    }

    @Test
    public void testLatestByMultipleSymbolsDoesNotNeedFullScan2() throws Exception {
        assertMemoryLeak(() -> {
            ff = new TestFilesFacadeImpl() {
                @Override
                public long openRO(LPSZ name) {
                    // Query should not scan the first partition
                    // all the latest values are in the second, third partition
                    if (Utf8s.containsAscii(name, "1970-01-01")) {
                        return -1;
                    }
                    return TestFilesFacadeImpl.INSTANCE.openRO(name);
                }
            };
            execute("create table t as (" +
                    "select rnd_symbol('a', 'b') s, rnd_symbol('c', 'd') s2, timestamp_sequence(0, 60*60*1000*1000L)::" + timestampType.getTypeName() + " ts from long_sequence(49)" +
                    ") timestamp(ts) partition by DAY");
            execute("insert into t values ('a', 'e', '1970-01-01T01:01:01.000000Z')");

            String suffix = getTimestampSuffix(timestampType.getTypeName());
            assertQuery("select ts, s2, s from t " +
                    "where s2 = 'c' " +
                    "latest on ts partition by s, s2")
                    .timestamp("ts")
                    .expectSize()
                    .returns("ts\ts2\ts\n" +
                            "1970-01-02T23:00:00.000000" + suffix + "\tc\ta\n" +
                            "1970-01-03T00:00:00.000000" + suffix + "\tc\tb\n");
        });
    }

    @Test
    public void testLatestByMultipleSymbolsDoesNotNeedFullScan3() throws Exception {
        assertMemoryLeak(() -> {
            ff = new TestFilesFacadeImpl() {
                @Override
                public long openRO(LPSZ name) {
                    // Query should not scan the first partition
                    // all the latest values are in the second, third partition
                    if (Utf8s.containsAscii(name, "1970-01-01")) {
                        return -1;
                    }
                    return TestFilesFacadeImpl.INSTANCE.openRO(name);
                }
            };
            execute("create table t as (" +
                    "select rnd_symbol('a', 'b') s, rnd_symbol('c', 'd') s2, timestamp_sequence(0, 60*60*1000*1000L)::" + timestampType.getTypeName() + " ts from long_sequence(49)" +
                    ") timestamp(ts) partition by DAY");
            execute("insert into t values ('a', 'e', '1970-01-01T01:01:01.000000Z')");

            String suffix = getTimestampSuffix(timestampType.getTypeName());
            assertQuery("select * from t where s2 = 'c' latest on ts partition by s, s2 " +
                    "union all " +
                    "select * from t where s2 = 'd' latest on ts partition by s, s2")
                    .noRandomAccess()
                    .expectSize()
                    .returns("s\ts2\tts\n" +
                            "a\tc\t1970-01-02T23:00:00.000000" + suffix + "\n" +
                            "b\tc\t1970-01-03T00:00:00.000000" + suffix + "\n" +
                            "a\td\t1970-01-02T18:00:00.000000" + suffix + "\n" +
                            "b\td\t1970-01-02T19:00:00.000000" + suffix + "\n");
        });
    }

    @Test
    public void testLatestByMultipleSymbolsResizeLimit() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_MAP_MAX_RESIZES, 0);
        setProperty(PropertyKey.CAIRO_SQL_SMALL_MAP_KEY_CAPACITY, 32);
        setProperty(PropertyKey.CAIRO_SQL_SMALL_MAP_PAGE_SIZE, 32 * 1024);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE symbol_groups AS (SELECT ('a' || (x % 100))::SYMBOL s, ('b' || (x / 100))::SYMBOL t,"
                    + " 'c'::SYMBOL u, x v, (x * 1_000_000L)::" + timestampType.getTypeName() + " ts"
                    + " FROM long_sequence(10_000)) TIMESTAMP(ts) PARTITION BY DAY");
            for (String keys : new String[]{"s, t", "s, t, u"}) {
                assertQuery("SELECT count() FROM (SELECT v FROM symbol_groups WHERE v <= 2_000 LATEST ON ts PARTITION BY " + keys + ")")
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n2000\n");
                final String latest = "SELECT v FROM symbol_groups LATEST ON ts PARTITION BY " + keys;
                if (!isBatchEngine()) {
                    assertQuery(latest).failsWith("limit of 0 resizes exceeded");
                } else {
                    // the batch engine counts no resizes: the memory limit of the query stops it
                    assertBatchMemoryLimit(latest, 262_144);
                }
            }
        });
    }

    @Test
    public void testLatestByMultipleSymbolsUnfilteredDoesNotNeedFullScan() throws Exception {
        assertMemoryLeak(() -> {
            ff = new TestFilesFacadeImpl() {
                @Override
                public long openRO(LPSZ name) {
                    // Query should not scan the first partition
                    // all the latest values are in the second, third partition
                    if (Utf8s.containsAscii(name, "1970-01-01")) {
                        return -1;
                    }
                    return TestFilesFacadeImpl.INSTANCE.openRO(name);
                }
            };
            execute("create table t as (" +
                    "select rnd_symbol('a', 'b') s, rnd_symbol('c', 'd') s2, timestamp_sequence(0, 60*60*1000*1000L)::" + timestampType.getTypeName() + " ts from long_sequence(49)" +
                    ") timestamp(ts) partition by DAY");

            String suffix = getTimestampSuffix(timestampType.getTypeName());
            assertQuery("select ts, s2, s from t " +
                    "latest on ts partition by s, s2")
                    .timestamp("ts")
                    .expectSize()
                    .returns("ts\ts2\ts\n" +
                            "1970-01-02T18:00:00.000000" + suffix + "\td\ta\n" +
                            "1970-01-02T19:00:00.000000" + suffix + "\td\tb\n" +
                            "1970-01-02T23:00:00.000000" + suffix + "\tc\ta\n" +
                            "1970-01-03T00:00:00.000000" + suffix + "\tc\tb\n");
        });
    }

    @Test
    public void testLatestByMultipleSymbolsWithNullInSymbolsDoesNotNeedFullScan() throws Exception {
        assertMemoryLeak(() -> {
            ff = new TestFilesFacadeImpl() {
                @Override
                public long openRO(LPSZ name) {
                    // Query should not scan the first partition
                    // all the latest values are in the second, third partition
                    if (Utf8s.containsAscii(name, "1970-01-01")) {
                        return -1;
                    }
                    return TestFilesFacadeImpl.INSTANCE.openRO(name);
                }
            };
            execute("create table t as (" +
                    "select rnd_symbol('a', 'b', null) s, rnd_symbol('c', null) s2, rnd_symbol('d', null) s3, timestamp_sequence(0, 60*60*1000*1000L)::" + timestampType.getTypeName() + " ts " +
                    "from long_sequence(100)" +
                    ") timestamp(ts) partition by DAY");

            String suffix = getTimestampSuffix(timestampType.getTypeName());
            assertQuery("t " +
                    "where s in ('a', 'b', null) " +
                    "latest on ts partition by s3, s2, s")
                    .timestamp("ts")
                    .expectSize()
                    .returns("s\ts2\ts3\tts\n" +
                            "\tc\t\t1970-01-03T19:00:00.000000" + suffix + "\n" +
                            "b\tc\t\t1970-01-04T00:00:00.000000" + suffix + "\n" +
                            "\t\td\t1970-01-04T05:00:00.000000" + suffix + "\n" +
                            "a\t\t\t1970-01-04T07:00:00.000000" + suffix + "\n" +
                            "a\t\td\t1970-01-04T11:00:00.000000" + suffix + "\n" +
                            "a\tc\t\t1970-01-04T17:00:00.000000" + suffix + "\n" +
                            "b\tc\td\t1970-01-04T20:00:00.000000" + suffix + "\n" +
                            "b\t\t\t1970-01-04T23:00:00.000000" + suffix + "\n" +
                            "\t\t\t1970-01-05T00:00:00.000000" + suffix + "\n" +
                            "a\tc\td\t1970-01-05T01:00:00.000000" + suffix + "\n" +
                            "b\t\td\t1970-01-05T02:00:00.000000" + suffix + "\n" +
                            "\tc\td\t1970-01-05T03:00:00.000000" + suffix + "\n");
        });
    }

    @Test
    public void testLatestByMultipleSymbolsWithNullInSymbolsUnfilteredDoesNotNeedFullScan() throws Exception {
        assertMemoryLeak(() -> {
            ff = new TestFilesFacadeImpl() {
                @Override
                public long openRO(LPSZ name) {
                    // Query should not scan the first partition
                    // all the latest values are in the second, third partition
                    if (Utf8s.containsAscii(name, "1970-01-01")) {
                        return -1;
                    }
                    return TestFilesFacadeImpl.INSTANCE.openRO(name);
                }
            };
            execute("create table t as (" +
                    "select rnd_symbol('a', 'b', null) s, rnd_symbol('c', null) s2, rnd_symbol('d', null) s3, timestamp_sequence(0, 60*60*1000*1000L)::" + timestampType.getTypeName() + " ts " +
                    "from long_sequence(100)" +
                    ") timestamp(ts) partition by DAY");

            String suffix = getTimestampSuffix(timestampType.getTypeName());
            assertQuery("t " +
                    "latest on ts partition by s3, s2, s")
                    .timestamp("ts")
                    .expectSize()
                    .returns("s\ts2\ts3\tts\n" +
                            "\tc\t\t1970-01-03T19:00:00.000000" + suffix + "\n" +
                            "b\tc\t\t1970-01-04T00:00:00.000000" + suffix + "\n" +
                            "\t\td\t1970-01-04T05:00:00.000000" + suffix + "\n" +
                            "a\t\t\t1970-01-04T07:00:00.000000" + suffix + "\n" +
                            "a\t\td\t1970-01-04T11:00:00.000000" + suffix + "\n" +
                            "a\tc\t\t1970-01-04T17:00:00.000000" + suffix + "\n" +
                            "b\tc\td\t1970-01-04T20:00:00.000000" + suffix + "\n" +
                            "b\t\t\t1970-01-04T23:00:00.000000" + suffix + "\n" +
                            "\t\t\t1970-01-05T00:00:00.000000" + suffix + "\n" +
                            "a\tc\td\t1970-01-05T01:00:00.000000" + suffix + "\n" +
                            "b\t\td\t1970-01-05T02:00:00.000000" + suffix + "\n" +
                            "\tc\td\t1970-01-05T03:00:00.000000" + suffix + "\n");
        });
    }

    @Test
    public void testLatestByOverGenerateSeries() throws Exception {
        // A table function leaf holds the LATEST ON nodes itself and has no nested model, so
        // generateLatestBy() used to trip 'assert nested != null' (an NPE with assertions off).
        assertQuery(
                """
                        SELECT * FROM generate_series(
                          '2021-01-01T00:00:00.000000Z'::timestamp,
                          '2021-01-01T00:00:03.000000Z'::timestamp,
                          1_000_000L)
                        LATEST ON generate_series PARTITION BY generate_series"""
        ).expectSize().returns("""
                generate_series
                2021-01-01T00:00:00.000000Z
                2021-01-01T00:00:01.000000Z
                2021-01-01T00:00:02.000000Z
                2021-01-01T00:00:03.000000Z
                """);
    }

    @Test
    public void testLatestByOverGenerateSeriesConstantFalseFilter() throws Exception {
        assertQuery(
                """
                        SELECT * FROM generate_series(
                          '2021-01-01T00:00:00.000000Z'::timestamp,
                          '2021-01-01T00:00:03.000000Z'::timestamp,
                          1_000_000L)
                        WHERE 1 > 2
                        LATEST ON generate_series PARTITION BY generate_series"""
        ).returns("generate_series\n");
    }

    @Test
    public void testLatestByOverGenerateSeriesDescending() throws Exception {
        // A negative step makes the base scan descend, so generateLatestBy() must leave
        // orderedByTimestampAsc unset: the cursor then stores and compares timestamps instead of
        // trusting the scan order. The rows alone cannot prove that - PARTITION BY generate_series keys
        // on the timestamp itself, so every key holds exactly one row and both map builds agree - hence
        // the plan assertion, which goes red the moment a descending base counts as ascending.
        assertQuery(
                """
                        SELECT * FROM generate_series(
                          '2021-01-01T00:00:03.000000Z'::timestamp,
                          '2021-01-01T00:00:00.000000Z'::timestamp,
                          -1_000_000L)
                        LATEST ON generate_series PARTITION BY generate_series"""
        ).expectSize()
                .withPlanContaining("LatestBy light order_by_timestamp: false")
                .withBatchPlanContaining("Latest By", "Function Scan", "generate_series")
                .returns("""
                        generate_series
                        2021-01-01T00:00:03.000000Z
                        2021-01-01T00:00:02.000000Z
                        2021-01-01T00:00:01.000000Z
                        2021-01-01T00:00:00.000000Z
                        """);
    }

    @Test
    public void testLatestByOverSubQueryFilterLimitNotPushedDown() throws Exception {
        // A LATEST ON over a sub-query with a residual WHERE and a LIMIT used to push the limit
        // advice into the base async filter, truncating it to the first N rows. LATEST ON then saw
        // only that prefix and returned the latest row per key within it (the earliest rows
        // overall). The literal WHERE folds away (no filter to push into) and stayed correct; only
        // the runtime-constant (bind-variable) residual async filter diverged. Pin the latest-per-key
        // rows and cross-check the bind form against the equivalent no-filter form.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp(
                    "CREATE TABLE t (sym SYMBOL, v LONG, ts #TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY;",
                    timestampType.getTypeName()
            );
            // Six day-1 rows then two day-2 rows. The latest row per key is in day 2 (v=7, v=8);
            // the first four rows are all day 1, so a limit pushed below LATEST ON would pick
            // a=v3, b=v4 from day 1 instead.
            executeWithRewriteTimestamp(
                    "INSERT INTO t VALUES " +
                            "('a', 1, '2024-01-01T00:00:00.000000Z'::#TIMESTAMP)," +
                            "('b', 2, '2024-01-01T01:00:00.000000Z'::#TIMESTAMP)," +
                            "('a', 3, '2024-01-01T02:00:00.000000Z'::#TIMESTAMP)," +
                            "('b', 4, '2024-01-01T03:00:00.000000Z'::#TIMESTAMP)," +
                            "('a', 5, '2024-01-01T04:00:00.000000Z'::#TIMESTAMP)," +
                            "('b', 6, '2024-01-01T05:00:00.000000Z'::#TIMESTAMP)," +
                            "('a', 7, '2024-01-02T00:00:00.000000Z'::#TIMESTAMP)," +
                            "('b', 8, '2024-01-02T01:00:00.000000Z'::#TIMESTAMP);",
                    timestampType.getTypeName()
            );

            // A column-free runtime constant (TIMESTAMP vs DATE compare behind a bind variable)
            // that always evaluates to true - the exact shape the query fuzzer surfaced.
            bindVariableService.clear();
            bindVariableService.setStr("b0", "2024-01-01T00:00:00.000000Z");

            final String bind = "WITH cte0 AS (SELECT sym AS r0, v AS r1, ts AS r7 FROM t) " +
                    "SELECT r0, r1 FROM cte0 WHERE :b0::timestamp < '2024-09-22'::date " +
                    "LATEST ON r7 PARTITION BY r0 ORDER BY r7 ASC LIMIT 4";
            final String noFilter = "WITH cte0 AS (SELECT sym AS r0, v AS r1, ts AS r7 FROM t) " +
                    "SELECT r0, r1 FROM cte0 " +
                    "LATEST ON r7 PARTITION BY r0 ORDER BY r7 ASC LIMIT 4";

            // Canonical latest-per-key answer (no timestamp in the projection, so
            // format-independent across the timestamp-type parameterizations).
            assertQuery(bind).expectSize().returns("r0\tr1\na\t7\nb\t8\n");

            // The residual-filter form must match the equivalent no-filter form.
            assertSqlCursors(noFilter, bind);
        });
    }

    @Test
    public void testLatestByOverSubQueryRejectedKeyDoesNotLeak() throws Exception {
        // generateLatestBy used to leak its input factory - and the async page-frame circuit
        // breaker (NATIVE_CB2) the factory transitively owns - when latest by over a sub-query was
        // rejected at codegen because the partition key is an unsupported type (DECIMAL). The
        // CTE keeps latest by over a sub-query (not pushed into the table scan), and under a worker
        // pool the WHERE compiles to an async filter that allocates the breaker at compile time, so
        // the rejection must free the half-built factory tree and leak nothing.
        TestUtils.assertMemoryLeak(() -> {
            final WorkerPool pool = new WorkerPool(() -> 4);
            TestUtils.execute(
                    pool,
                    (engine, compiler, sqlExecutionContext) -> {
                        engine.execute(
                                "CREATE TABLE x (ts TIMESTAMP, v LONG, d DECIMAL(18,1)) TIMESTAMP(ts) PARTITION BY DAY",
                                sqlExecutionContext
                        );
                        engine.execute(
                                "INSERT INTO x SELECT (x * 1_000_000L)::timestamp, x, x::decimal(18,1) FROM long_sequence(1_000)",
                                sqlExecutionContext
                        );
                        // The leak is only observable while the sub-query's filter compiles to an
                        // ASYNC filter: its PageFrameSequence allocates the circuit breaker at
                        // compile time, and that is the native memory the rejected codegen used to
                        // strand. Pin that routing here - if parallel-filter routing ever changes,
                        // the base factory holds no native memory and the assertion below would
                        // pass green with the leak reintroduced. Same table, same WHERE, same
                        // worker pool; only the LATEST ON is dropped.
                        if (sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH) {
                            // LEGACY compiles the sub-query filter to an Async*FilteredRecordCursorFactory whose
                            // PageFrameSequence allocates the circuit breaker at compile time; BATCH compiles into BatchRecordCursorFactory.
                            try (RecordCursorFactory base = engine.select(
                                    "WITH cte0 AS (SELECT * FROM x) SELECT * FROM cte0 WHERE v > 0",
                                    sqlExecutionContext
                            )) {
                                // engine.select() hands back a QueryProgress wrapper; the filter sits under it.
                                // Either async variant will do - both own the PageFrameSequence that
                                // allocates the circuit breaker; which one compiles depends on the JIT.
                                final RecordCursorFactory filter = base.getBaseFactory();
                                Assert.assertTrue(
                                        "the sub-query filter must compile to an async filter for this test to observe the "
                                                + "leak, but got " + filter.getClass().getSimpleName(),
                                        filter instanceof AsyncFilteredRecordCursorFactory
                                                || filter instanceof AsyncJitFilteredRecordCursorFactory
                                );
                            }
                        }
                        try (RecordCursorFactory ignore = engine.select(
                                "WITH cte0 AS (SELECT * FROM x) SELECT * FROM cte0 WHERE v > 0 LATEST ON ts PARTITION BY d",
                                sqlExecutionContext
                        )) {
                            Assert.fail("expected the query to be rejected for the DECIMAL partition key");
                        } catch (SqlException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), "invalid type, only");
                        }
                    },
                    configuration,
                    LOG
            );
        });
    }

    @Test
    public void testLatestByPairKeysWithNullSecondSymbol() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE pair_nulls (s SYMBOL, t SYMBOL, v INT, ts " + timestampType.getTypeName()
                    + ") TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO pair_nulls VALUES
                    ('a', NULL, 1, '2024-01-01T00:00:01Z'),
                    ('b', NULL, 2, '2024-01-01T00:00:02Z'),
                    ('a', 'x', 3, '2024-01-01T00:00:03Z'),
                    ('b', 'x', 4, '2024-01-01T00:00:04Z'),
                    ('a', NULL, 5, '2024-01-01T00:00:05Z'),
                    ('b', NULL, 6, '2024-01-01T00:00:06Z')
                    """);
            final String expected = "s\tt\tv\na\tx\t3\nb\tx\t4\na\t\t5\nb\t\t6\n";
            assertQuery("SELECT s, t, v FROM pair_nulls LATEST ON ts PARTITION BY s, t").sizeMayVary().returns(expected);
            assertQuery("SELECT s, t, v FROM pair_nulls WHERE v > 0 LATEST ON ts PARTITION BY s, t").sizeMayVary().returns(expected);
        });
    }

    @Test
    public void testLatestByFilterCrossesSortAndLimit() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lrows (s SYMBOL, v DOUBLE, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO lrows VALUES
                    ('a', 1, '2024-01-01T00:00:00Z'),
                    ('b', 20, '2024-01-01T01:00:00Z'),
                    ('a', 11, '2024-01-02T00:00:00Z'),
                    ('c', 5, '2024-01-01T02:00:00Z'),
                    ('b', 2, '2024-01-03T00:00:00Z')
                    """);
            final String latest = "SELECT ts, s, v FROM (SELECT * FROM lrows LATEST ON ts PARTITION BY s) ORDER BY ";
            final String reference = "SELECT ts, s, v FROM (SELECT ts, s, v, row_number() OVER (PARTITION BY s ORDER BY ts DESC) rn FROM lrows) "
                    + "WHERE rn = 1 AND v > 1 ORDER BY ";
            final String ascending = replaceTimestampSuffix("""
                    ts\ts\tv
                    2024-01-01T02:00:00.000000Z\tc\t5.0
                    2024-01-02T00:00:00.000000Z\ta\t11.0
                    2024-01-03T00:00:00.000000Z\tb\t2.0
                    """, timestampType.getTypeName());
            // LATEST BY emits its rows by ascending timestamp, so the filter reads it directly and the sort goes.
            assertQuery("SELECT * FROM (" + latest + "ts) WHERE v > 1")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Filter filter: 1<v")
                    .withPlanNotContaining("Sort", "sort")
                    .withBatchPlanContaining("Filter", "Latest By", "filter: v > 1")
                    .withBatchPlanNotContaining("Sort", "Top K")
                    .returns(ascending);
            assertSqlCursors(reference + "ts", "SELECT * FROM (" + latest + "ts) WHERE v > 1");
            // A sort by more keys, or by descending timestamp, stays over the filter.
            assertQuery("SELECT * FROM (" + latest + "ts, v) WHERE v > 1")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("keys: [ts, v]", "Filter filter: 1<v")
                    .withBatchPlanContaining("Sort", "keys: [ts, v]", "Filter", "filter: v > 1")
                    .returns(ascending);
            assertSqlCursors(reference + "ts, v", "SELECT * FROM (" + latest + "ts, v) WHERE v > 1");
            assertQuery("SELECT * FROM (" + latest + "ts DESC) WHERE v > 1")
                    .noLeakCheck()
                    .timestampDesc("ts")
                    .withPlanContaining("keys: [ts desc]", "Filter filter: 1<v")
                    .withBatchPlanContaining("Sort", "keys: [ts desc]", "Filter", "filter: v > 1")
                    .returns(replaceTimestampSuffix("""
                            ts\ts\tv
                            2024-01-03T00:00:00.000000Z\tb\t2.0
                            2024-01-02T00:00:00.000000Z\ta\t11.0
                            2024-01-01T02:00:00.000000Z\tc\t5.0
                            """, timestampType.getTypeName()));
            assertSqlCursors(reference + "ts DESC", "SELECT * FROM (" + latest + "ts DESC) WHERE v > 1");
            // Under a LIMIT without an order, only a selector of one key moves below LATEST BY: rows of several keys
            // would come back in key order.
            final String limited = "SELECT v FROM (SELECT s, v FROM lrows LATEST ON ts PARTITION BY s) WHERE s IN ";
            final String limitedReference = "SELECT v FROM (SELECT s, v, ts, row_number() OVER (PARTITION BY s ORDER BY ts DESC) rn FROM lrows) "
                    + "WHERE rn = 1 AND s IN ";
            assertQuery(limited + "('a', 'b') LIMIT 1").noLeakCheck().returns("v\n11.0\n");
            assertSqlCursors(limitedReference + "('a', 'b') ORDER BY ts LIMIT 1", limited + "('a', 'b') LIMIT 1");
            assertQuery(limited + "('b') LIMIT 1").noLeakCheck().returns("v\n2.0\n");
            assertSqlCursors(limitedReference + "('b') LIMIT 1", limited + "('b') LIMIT 1");
            final String eitherKey = "SELECT v FROM (SELECT s, v FROM lrows LATEST ON ts PARTITION BY s) WHERE s = 'a' OR s = 'b' LIMIT 1";
            assertQuery(eitherKey).noLeakCheck().returns("v\n11.0\n");
            assertSqlCursors(limitedReference + "('a', 'b') ORDER BY ts LIMIT 1", eitherKey);
        });
    }

    @Test
    public void testLatestByPairKeysUnderKeyTestsThatBoundNoKey() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE pair_tests (s SYMBOL, t SYMBOL, u SYMBOL, v INT, f BOOLEAN, ts " + timestampType.getTypeName()
                    + ") TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO pair_tests VALUES
                    ('a', 'x', 'a', 1, false, '2024-01-01T00:00:00Z'),
                    ('b', 'x', 'b', 2, true, '2024-01-01T01:00:00Z'),
                    ('a', 'y', 'c', 3, false, '2024-01-01T02:00:00Z'),
                    ('a', 'x', 'b', 4, true, '2024-01-02T00:00:00Z'),
                    ('b', 'y', 'a', 5, false, '2024-01-02T01:00:00Z'),
                    ('c', 'x', 'c', 6, true, '2024-01-02T02:00:00Z')
                    """);
            final String notA = "s\tt\tv\nb\tx\t2\nb\ty\t5\nc\tx\t6\n";
            final String[][] cases = {
                    {"'a' != s", notA},
                    {"NOT s IN ('a')", notA},
                    {"s IN ('a', 'b') AND 'a' != s", "s\tt\tv\nb\tx\t2\nb\ty\t5\n"},
                    {"u != s", "s\tt\tv\na\ty\t3\na\tx\t4\nb\ty\t5\n"},
                    {"NOT u IN ('a')", "s\tt\tv\nb\tx\t2\na\ty\t3\na\tx\t4\nc\tx\t6\n"},
                    {"NOT v > 4", "s\tt\tv\nb\tx\t2\na\ty\t3\na\tx\t4\n"},
                    {"s::SYMBOL = 'a'", "s\tt\tv\na\ty\t3\na\tx\t4\n"},
                    {"NOT f", "s\tt\tv\na\tx\t1\na\ty\t3\nb\ty\t5\n"}
            };
            for (String[] c : cases) {
                final String sql = "SELECT s, t, v FROM pair_tests WHERE " + c[0] + " LATEST ON ts PARTITION BY s, t";
                assertQuery(sql).noLeakCheck().sizeMayVary().returns(c[1]);
                assertSqlCursors("SELECT s, t, v FROM (SELECT s, t, v, ts, row_number() OVER (PARTITION BY s, t ORDER BY ts DESC) rn "
                        + "FROM pair_tests WHERE " + c[0] + ") WHERE rn = 1 ORDER BY ts", sql);
            }
        });
    }

    @Test
    public void testLatestByPartitionByByte() throws Exception {
        testLatestByPartitionBy("byte", "1", "2");
    }

    @Test
    public void testLatestByPartitionByDate() throws Exception {
        testLatestByPartitionBy("date", "'2020-05-05T00:00:00.000Z'", "'2020-05-06T00:00:00.000Z'");
    }

    @Test
    public void testLatestByPartitionByDesignatedTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("create table forecasts (when #TIMESTAMP, ts #TIMESTAMP, temperature double) timestamp(ts) partition by day", timestampType.getTypeName());

            // forecasts for 2020-05-05
            execute("insert into forecasts values " +
                    "  ('2020-05-05', '2020-05-02', 40), " +
                    "  ('2020-05-05', '2020-05-03', 41), " +
                    "  ('2020-05-05', '2020-05-04', 42)"
            );

            // forecasts for 2020-05-06
            execute("insert into forecasts values " +
                    "  ('2020-05-06', '2020-05-01', 140), " +
                    "  ('2020-05-06', '2020-05-03', 141), " +
                    "  ('2020-05-06', '2020-05-05', 142), " +// this row has the same ts as following one and will be de-duped
                    "  ('2020-05-07', '2020-05-05', 143)"
            );

            // PARTITION BY <DESIGNATED_TIMESTAMP> is perhaps a bit silly, but it is a valid query. so let's check it's working as expected
            String query = "select when, ts, temperature from forecasts latest on ts partition by ts";
            String suffix = getTimestampSuffix(timestampType.getTypeName());
            String expected = "when\tts\ttemperature\n" +
                    "2020-05-06T00:00:00.000000" + suffix + "\t2020-05-01T00:00:00.000000" + suffix + "\t140.0\n" +
                    "2020-05-05T00:00:00.000000" + suffix + "\t2020-05-02T00:00:00.000000" + suffix + "\t40.0\n" +
                    "2020-05-06T00:00:00.000000" + suffix + "\t2020-05-03T00:00:00.000000" + suffix + "\t141.0\n" +
                    "2020-05-05T00:00:00.000000" + suffix + "\t2020-05-04T00:00:00.000000" + suffix + "\t42.0\n" +
                    "2020-05-07T00:00:00.000000" + suffix + "\t2020-05-05T00:00:00.000000" + suffix + "\t143.0\n";

            assertQuery(query)
                    .timestamp("ts")
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testLatestByPartitionByDouble() throws Exception {
        testLatestByPartitionBy("double", "0.0", "1.0");
    }

    @Test
    public void testLatestByPartitionByFloat() throws Exception {
        testLatestByPartitionBy("float", "0.0", "1.0");
    }

    @Test
    public void testLatestByPartitionByGeoByte() throws Exception {
        testLatestByPartitionBy("geohash(1c)", "#u", "#v");
    }

    @Test
    public void testLatestByPartitionByGeoInt() throws Exception {
        testLatestByPartitionBy("geohash(4c)", "#uuuu", "#vvvv");
    }

    @Test
    public void testLatestByPartitionByGeoLong() throws Exception {
        testLatestByPartitionBy("geohash(7c)", "#uuuuuuu", "#vvvvvvv");
    }

    @Test
    public void testLatestByPartitionByGeoShort() throws Exception {
        testLatestByPartitionBy("geohash(2c)", "#uu", "#vv");
    }

    @Test
    public void testLatestByPartitionByTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("create table forecasts (when  #TIMESTAMP, version #TIMESTAMP, temperature double) timestamp(version) partition by day", timestampType.getTypeName());

            // forecasts for 2020-05-05
            execute("insert into forecasts values " +
                    "  ('2020-05-05', '2020-05-02', 40), " +
                    "  ('2020-05-05', '2020-05-03', 41), " +
                    "  ('2020-05-05', '2020-05-04', 42)"
            );

            // forecasts for 2020-05-06
            execute("insert into forecasts values " +
                    "  ('2020-05-06', '2020-05-01', 140), " +
                    "  ('2020-05-06', '2020-05-03', 141), " +
                    "  ('2020-05-06', '2020-05-05', 142)"
            );

            String query = "select when, version, temperature from forecasts latest on version partition by when";
            String suffix = getTimestampSuffix(timestampType.getTypeName());
            String expected = "when\tversion\ttemperature\n" +
                    "2020-05-05T00:00:00.000000" + suffix + "\t2020-05-04T00:00:00.000000" + suffix + "\t42.0\n" +
                    "2020-05-06T00:00:00.000000" + suffix + "\t2020-05-05T00:00:00.000000" + suffix + "\t142.0\n";

            assertQuery(query)
                    .timestamp("version")
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testLatestByOverWrappedDescendingSubQuery() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts " + timestampType.getTypeName() + ", k SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('2024-01-01T00:00', 'A', 1), ('2024-01-01T00:00', 'B', 2), ('2024-01-01T01:00', 'A', 3), ('2024-01-01T01:00', 'B', 4)");
            final String expected = replaceTimestampSuffix1("""
                    ts\tk\tv
                    2024-01-01T01:00:00.000000Z\tA\t3
                    2024-01-01T01:00:00.000000Z\tB\t4
                    """, timestampType.getTypeName());
            for (boolean parallel : new boolean[]{true, false}) {
                sqlExecutionContext.setParallelGroupByEnabled(parallel);
                assertQuery("SELECT * FROM (SELECT * FROM (SELECT * FROM t ORDER BY ts DESC)) LATEST ON ts PARTITION BY k ORDER BY ts, k")
                        .noLeakCheck()
                        .timestamp("ts")
                        .expectSize()
                        .withPlanContaining("LatestBy light order_by_timestamp: false")
                        .withBatchPlanContaining("Sort", "Latest By", "Table Scan", "order: ts desc")
                        .returns(expected);
                final String[] plan = parallel
                        ? new String[]{"LatestBy\n", "Materialize", "Stream Group By", "backward scan"}
                        : new String[]{"LatestBy light order_by_timestamp: false"};
                assertQuery("SELECT * FROM (SELECT * FROM (SELECT ts, k, sum(v) v FROM t SAMPLE BY 1h ORDER BY ts DESC)) LATEST ON ts PARTITION BY k ORDER BY ts, k")
                        .noLeakCheck()
                        .timestamp("ts")
                        .expectSize()
                        .withPlanContaining(plan)
                        .withBatchPlanContaining("Sort", "Latest By", "Stream Group By", "order: ts desc")
                        .returns(expected);
            }
            assertQuery("SELECT * FROM (SELECT * FROM (SELECT * FROM t ORDER BY ts)) LATEST ON ts PARTITION BY k ORDER BY ts, k")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .withPlanContaining("LatestBy light order_by_timestamp: true")
                    .withBatchPlanContaining("Sort", "Latest By", "Table Scan")
                    .withBatchPlanNotContaining("order: ts desc")
                    .returns(expected);

            execute("CREATE TABLE t2 (ts " + timestampType.getTypeName() + ", ts2 " + timestampType.getTypeName() + ", k SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t2 VALUES
                        ('2024-01-01T00:00', '2024-01-01T03:00', 'A', 1), ('2024-01-01T00:00', '2024-01-01T02:00', 'B', 2),
                        ('2024-01-01T01:00', '2024-01-01T01:00', 'A', 3), ('2024-01-01T01:00', '2024-01-01T00:00', 'B', 4)""");
            assertQuery("SELECT k, v FROM (SELECT * FROM (SELECT * FROM t2)) LATEST ON ts2 PARTITION BY k ORDER BY k")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("LatestBy light order_by_timestamp: false")
                    .withBatchPlanContaining("Sort", "Latest By", "timestamp: ts2")
                    .returns("""
                            k\tv
                            A\t1
                            B\t2
                            """);
        });
    }

    @Test
    public void testLatestBySubQueryInitializesSymbolTables() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE 'offer_exchanges' (" +
                    "pair SYMBOL CAPACITY 100000 INDEX, " +
                    "rate DOUBLE, " +
                    "volume_a DOUBLE, " +
                    "volume_b DOUBLE, " +
                    "buyer STRING, " +
                    "seller STRING, " +
                    "taker STRING, " +
                    "provider STRING, " +
                    "autobridged STRING, " +
                    "tx_hash STRING, " +
                    "ledger_index INT, " +
                    "sequence INT, " +
                    "ts #TIMESTAMP" +
                    ") TIMESTAMP(ts) PARTITION BY MONTH;", timestampType.getTypeName());
            execute("insert into offer_exchanges values ('abc', 1.1, 1.1, 1.1, 'abc', 'def', 'zxy', 'a', 'some hash', 'foo', 123, 5, '2024-01-29T15:00:00.000Z')");
            execute("insert into offer_exchanges values ('abc', 1.1, 1.1, 1.1, 'abc', 'def', 'zxy', 'a', 'some hash', 'foo', 123, 5, '2024-01-30T15:01:00.000Z')");

            String suffix = getTimestampSuffix(timestampType.getTypeName());
            assertQuery("WITH first_selection as (" +
                    "  SELECT pair, first(rate) AS open, last(rate) AS close, min(rate) AS low, max(rate) AS high, " +
                    "         sum(volume_a) AS base_volume, sum(volume_b) AS counter_volume, count(*) AS exchanges " +
                    "  FROM 'offer_exchanges' " +
                    "  WHERE ts >= '2024-01-30T15:00:00.000Z'" +
                    "), " +
                    "second_selection as (" +
                    "  SELECT pair, rate as prev_rate, ts as prev_ts " +
                    "  FROM 'offer_exchanges' " +
                    "  WHERE ts < '2024-01-30T15:00:00.000Z' and pair in (SELECT pair FROM first_selection) " +
                    "  LATEST ON ts PARTITION BY pair " +
                    ") " +
                    "SELECT first_selection.pair, first_selection.open, first_selection.close, first_selection.low, first_selection.high," +
                    "       first_selection.base_volume, first_selection.counter_volume, first_selection.exchanges, second_selection.prev_rate, " +
                    "       second_selection.prev_ts " +
                    "FROM first_selection " +
                    "JOIN second_selection on (pair);")
                    .noRandomAccess()
                    .returns("pair\topen\tclose\tlow\thigh\tbase_volume\tcounter_volume\texchanges\tprev_rate\tprev_ts\n" +
                            "abc\t1.1\t1.1\t1.1\t1.1\t1.1\t1.1\t1\t1.1\t2024-01-29T15:00:00.000000" + suffix + "\n");
        });
    }

    @Test
    public void testLatestByRetainedFactoriesFollowSymbolMapReset() throws Exception {
        assertMemoryLeak(() -> {
            assertRetainedFactoriesFollowTruncate("reset_bypass", false, "BYPASS WAL", "TRUNCATE TABLE reset_bypass");
            assertRetainedFactoriesFollowTruncate("reset_keep", false, "BYPASS WAL", "TRUNCATE TABLE reset_keep KEEP SYMBOL MAPS");
            assertRetainedFactoriesFollowTruncate("reset_wal", false, "WAL", "TRUNCATE TABLE reset_wal");
            assertRetainedFactoriesFollowTruncate("reset_covering", true, "BYPASS WAL", "TRUNCATE TABLE reset_covering");
            assertRetainedFactoriesFollowTruncate("reset_covering_wal", true, "WAL", "TRUNCATE TABLE reset_covering_wal");
        });
    }

    @Test
    public void testSampleByFirstLastRetainedFactoryFollowsRebindAndTruncate() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE fl (g SYMBOL INDEX, v LONG, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO fl VALUES
                    ('aa', 10, '2024-01-01T00:00:01Z'),
                    ('aa', 11, '2024-01-01T00:00:02Z'),
                    ('bb', 20, '2024-01-01T00:00:03Z'),
                    ('bb', 21, '2024-01-01T00:00:04Z')
                    """);
            final String query = "SELECT first(v) f, last(v) l FROM fl WHERE g = :g SAMPLE BY 1h ALIGN TO FIRST OBSERVATION";
            bindVariableService.setStr("g", "aa");
            assertQuery(query).noLeakCheck().inferRandomAccess()
                    .withPlanContaining("SampleByFirstLast")
                    .withBatchPlanContaining("Sample By", "Frame Scan", "filter: g = :g")
                    .returns("f\tl\n10\t11\n");
            try (RecordCursorFactory factory = select(query)) {
                assertFactory(factory).withContext(sqlExecutionContext).inferRandomAccess().returns("f\tl\n10\t11\n");
                bindVariableService.setStr("g", "bb");
                assertFactory(factory).withContext(sqlExecutionContext).inferRandomAccess().returns("f\tl\n20\t21\n");
                execute("TRUNCATE TABLE fl");
                execute("""
                        INSERT INTO fl VALUES
                        ('cc', 30, '2024-01-01T00:00:05Z'),
                        ('aa', 40, '2024-01-01T00:00:06Z'),
                        ('bb', 50, '2024-01-01T00:00:07Z')
                        """);
                assertFactory(factory).withContext(sqlExecutionContext).inferRandomAccess().returns("f\tl\n50\t50\n");
                bindVariableService.setStr("g", "aa");
                assertFactory(factory).withContext(sqlExecutionContext).inferRandomAccess().returns("f\tl\n40\t40\n");
            }
        });
    }

    @Test
    public void testLatestByIncludedValuesWithStaleNullFlag() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab (s SYMBOL, id INT, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO tab VALUES ('A', 10, '2024-01-01T00:00:00Z'), (NULL, 20, '2024-01-01T01:00:00Z')");
            execute("CREATE TABLE wanted (k STRING)");
            execute("INSERT INTO wanted VALUES ('A')");
            unsetSymbolNullFlag("tab", "s");
            assertQuery("SELECT s, id FROM tab WHERE s IN (SELECT k FROM wanted) LATEST ON ts PARTITION BY s")
                    .noLeakCheck().inferRandomAccess().sizeMayVary().returns("s\tid\nA\t10\n");
            assertQuery("SELECT s, id FROM tab WHERE s IN ('A', 'Z') LATEST ON ts PARTITION BY s")
                    .noLeakCheck().inferRandomAccess().sizeMayVary().returns("s\tid\nA\t10\n");
        });
    }

    @Test
    public void testLatestByNullRowsAfterColumnTypeChange() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE converted (ts " + timestampType.getTypeName() + ", x INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO converted VALUES ('2024-01-05T00:00:00Z', 1), ('2024-01-05T01:00:00Z', 2)");
            execute("ALTER TABLE converted ADD COLUMN s STRING");
            execute("INSERT INTO converted VALUES ('2024-01-06T00:00:00Z', 3, 'A'), ('2024-01-01T00:00:00Z', 4, 'B')");
            execute("ALTER TABLE converted ALTER COLUMN s TYPE SYMBOL");
            final String[] predicates = {
                    "",
                    "WHERE s != NULL ",
                    "WHERE s != NULL AND x > 0 ",
                    "WHERE s NOT IN (NULL, 'A') ",
                    "WHERE s = NULL OR s = 'B' ",
                    "WHERE s IN (NULL, 'B') ",
                    "WHERE s = NULL ",
            };
            final String[] expected = {
                    "x\ts\n4\tB\n2\t\n3\tA\n",
                    "x\ts\n4\tB\n3\tA\n",
                    "x\ts\n4\tB\n3\tA\n",
                    "x\ts\n4\tB\n",
                    "x\ts\n4\tB\n2\t\n",
                    "x\ts\n4\tB\n2\t\n",
                    "x\ts\n2\t\n",
            };
            for (int i = 0; i < predicates.length; i++) {
                assertQuery("SELECT x, s FROM converted " + predicates[i] + "LATEST ON ts PARTITION BY s")
                        .noLeakCheck().inferRandomAccess().sizeMayVary().returns(expected[i]);
            }
        });
    }

    @Test
    public void testLatestByNullRowsWithStaleNullFlag() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE stale (ts " + timestampType.getTypeName() + ", x INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO stale VALUES ('2024-01-05T00:00:00Z', 1), ('2024-01-05T01:00:00Z', 2)");
            execute("ALTER TABLE stale ADD COLUMN s STRING");
            execute("INSERT INTO stale VALUES ('2024-01-06T00:00:00Z', 3, 'A'), ('2024-01-01T00:00:00Z', 4, 'B')");
            execute("ALTER TABLE stale ALTER COLUMN s TYPE SYMBOL");
            unsetSymbolNullFlag("stale", "s");
            for (int i = 0; i < 2; i++) {
                if (i == 1) {
                    execute("ALTER TABLE stale ALTER COLUMN s ADD INDEX");
                }
                assertQuery("SELECT x, s FROM stale WHERE s IN (SELECT NULL::STRING) AND x > 0 LATEST ON ts PARTITION BY s")
                        .noLeakCheck().inferRandomAccess().sizeMayVary().returns("x\ts\n2\t\n");
            }
            assertQuery("SELECT x, s FROM stale WHERE s IN (NULL, 'B') LATEST ON ts PARTITION BY s")
                    .noLeakCheck().inferRandomAccess().sizeMayVary().returns("x\ts\n4\tB\n2\t\n");
        });
    }

    @Test
    public void testLatestBySymbolComparisonFilterAcrossFactories() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE cmp (a SYMBOL, b SYMBOL, g SYMBOL INDEX, h SYMBOL, v LONG, ts " + timestampType.getTypeName()
                    + ") TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO cmp VALUES
                    ('p', 'p', 'x', 'm', 1, '2024-01-01T00:00:01Z'),
                    ('p', 'q', 'x', 'm', 2, '2024-01-01T00:00:02Z'),
                    ('r', 'r', 'y', 'n', 3, '2024-01-01T00:00:03Z'),
                    ('r', 'r', 'x', 'm', 4, '2024-01-01T00:00:04Z')
                    """);
            execute("CREATE TABLE cmp_keys (g STRING)");
            execute("INSERT INTO cmp_keys VALUES ('x')");
            bindVariableService.setStr("key", "m");
            final String[] queries = {
                    "SELECT v FROM cmp WHERE a = b LATEST ON ts PARTITION BY h",
                    "SELECT v FROM cmp WHERE a = b AND h = 'm' LATEST ON ts PARTITION BY h",
                    "SELECT v FROM cmp WHERE a = b AND h = :key LATEST ON ts PARTITION BY h",
                    "SELECT v FROM cmp WHERE a = b AND g IN (SELECT g FROM cmp_keys) LATEST ON ts PARTITION BY g",
                    "SELECT v FROM cmp WHERE a = b AND g IN ('x', 'y') LATEST ON ts PARTITION BY g",
                    "SELECT v FROM cmp WHERE a = b LATEST ON ts PARTITION BY v",
                    "SELECT v FROM cmp WHERE a = b LATEST ON ts PARTITION BY g, h",
            };
            final String[] expected = {"v\n3\n4\n", "v\n4\n", "v\n4\n", "v\n4\n", "v\n3\n4\n", "v\n1\n3\n4\n", "v\n3\n4\n"};
            for (int i = 0; i < queries.length; i++) {
                try (RecordCursorFactory factory = select(queries[i])) {
                    assertFactory(factory).withContext(sqlExecutionContext).sizeMayVary().returns(expected[i]);
                }
            }
        });
    }

    @Test
    public void testLatestBySymbolDifferentBindingService() throws Exception {
        // Test that a parametrized latest-by <symbol_column> is re-initialized to a different parameter value
        // when the query is re-executed with a different binding variable service

        assertMemoryLeak(() -> {
            execute("create table t as (" +
                    "select rnd_symbol('a', 'b', 'c') s, timestamp_sequence(0, 60*60*1000*1000L)::" + timestampType.getTypeName() + " ts from long_sequence(49)" +
                    ") timestamp(ts) partition by DAY");

            final String suffix = getTimestampSuffix(timestampType.getTypeName());
            // Each case re-executes the held factory under its OWN execution context with its OWN
            // bind-variable service, verifying the parametrized latest-by re-reads :sym from the
            // execution context's service - not a value cached at compile time.
            try (
                    SqlExecutionContextImpl contextC = new SqlExecutionContextImpl(engine, 1);
                    SqlExecutionContextImpl contextA = new SqlExecutionContextImpl(engine, 1)
            ) {
                contextC.with(AllowAllSecurityContext.INSTANCE, new BindVariableServiceImpl(configuration));
                contextA.with(AllowAllSecurityContext.INSTANCE, new BindVariableServiceImpl(configuration));

                final ObjList<BindVarTuple> cases = new ObjList<>();
                // sanity check: same value as compiled with, via a different service
                cases.add(BindVarTuple.ok(
                        "different service, sym=c",
                        "ts\ts\n1970-01-03T00:00:00.000000" + suffix + "\tc\n",
                        bindVariableService -> bindVariableService.setStr("sym", "c")
                ).withContext(contextC));
                // different value via a different service must yield a different result
                cases.add(BindVarTuple.ok(
                        "different service, sym=a",
                        "ts\ts\n1970-01-02T23:00:00.000000" + suffix + "\ta\n",
                        bindVariableService -> bindVariableService.setStr("sym", "a")
                ).withContext(contextA));

                assertQuery("select ts, s from t where s = :sym latest on ts partition by s")
                        .noLeakCheck()
                        .timestamp("ts")
                        .assertBinds(cases);
            }
        });
    }

    @Test
    public void testLatestBySymbolDifferentBindingServiceIndexed() throws Exception {
        // Same as testLatestBySymbolDifferentBindingService, but the symbol column is INDEXED,
        // which routes the query through LatestByValueDeferredIndexedRowCursorFactory.
        // That factory used to inherit the no-op RowCursorFactory.init(), so it never rebound
        // its bind-variable function to the executing context's service and kept resolving the
        // value of whichever execution compiled it.

        assertMemoryLeak(() -> {
            execute("create table t as (" +
                    "select rnd_symbol('a', 'b', 'c') s, timestamp_sequence(0, 60*60*1000*1000L)::" + timestampType.getTypeName() + " ts from long_sequence(49)" +
                    "), index(s) timestamp(ts) partition by DAY");

            final String suffix = getTimestampSuffix(timestampType.getTypeName());
            try (
                    SqlExecutionContextImpl contextC = new SqlExecutionContextImpl(engine, 1);
                    SqlExecutionContextImpl contextA = new SqlExecutionContextImpl(engine, 1)
            ) {
                contextC.with(AllowAllSecurityContext.INSTANCE, new BindVariableServiceImpl(configuration));
                contextA.with(AllowAllSecurityContext.INSTANCE, new BindVariableServiceImpl(configuration));

                final ObjList<BindVarTuple> cases = new ObjList<>();
                // sanity check: same value as compiled with, via a different service
                cases.add(BindVarTuple.ok(
                        "different service, sym=c",
                        "ts\ts\n1970-01-03T00:00:00.000000" + suffix + "\tc\n",
                        bindVariableService -> bindVariableService.setStr("sym", "c")
                ).withContext(contextC));
                // different value via a different service must yield a different result
                cases.add(BindVarTuple.ok(
                        "different service, sym=a",
                        "ts\ts\n1970-01-02T23:00:00.000000" + suffix + "\ta\n",
                        bindVariableService -> bindVariableService.setStr("sym", "a")
                ).withContext(contextA));

                assertQuery("select ts, s from t where s = :sym latest on ts partition by s")
                        .noLeakCheck()
                        .timestamp("ts")
                        .assertBinds(cases);
            }
        });
    }

    @Test
    public void testLatestBySymbolEmpty() throws Exception {
        assertMemoryLeak(() -> {
            ff = new TestFilesFacadeImpl() {
                @Override
                public long openRO(LPSZ name) {
                    // Query should not scan any partition, searched symbol values don't exist in symbol table
                    if (Utf8s.containsAscii(name, "1970-01-01") || Utf8s.containsAscii(name, "1970-01-02")) {
                        return -1;
                    }
                    return TestFilesFacadeImpl.INSTANCE.openRO(name);
                }
            };

            execute("create table t as (" +
                    "select " +
                    "x, " +
                    "rnd_symbol('g', 'd', 'f') s, " +
                    "timestamp_sequence(0, 60*60*1000*1000L)::" + timestampType.getTypeName() + " ts " +
                    "from long_sequence(40)" +
                    ") timestamp(ts) partition by DAY");

            assertQuery("t where s in ('a', 'b') latest on ts partition by s")
                    .timestamp("ts")
                    .expectSize()
                    .returns("x\ts\tts\n");
        });
    }

    @Test
    public void testLatestBySymbolManyDistinctValues() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t as (" +
                    "select " +
                    "x, " +
                    "rnd_symbol(10000, 1, 15, 1000) s, " +
                    "timestamp_sequence(0, 1000*1000L)::" + timestampType.getTypeName() + " ts " +
                    "from long_sequence(1000000)" +
                    ") timestamp(ts) partition by DAY");

            String distinctSymbols = selectDistinctSym();

            engine.releaseInactive();

            ff = new TestFilesFacadeImpl() {
                @Override
                public long openRO(LPSZ name) {
                    // Query should not scan the first partition
                    // all the latest values are in other partitions
                    if (Utf8s.containsAscii(name, "1970-01-01")) {
                        return -1;
                    }
                    return TestFilesFacadeImpl.INSTANCE.openRO(name);
                }
            };

            String suffix = getTimestampSuffix(timestampType.getTypeName());
            assertQuery("select min(ts), max(ts) from (select ts, x, s from t latest on ts partition by s)")
                    .noRandomAccess()
                    .expectSize()
                    .returns("min\tmax\n" +
                            "1970-01-11T15:33:16.000000" + suffix + "\t1970-01-12T13:46:39.000000" + suffix + "\n");

            assertQuery("select min(ts), max(ts) from (" +
                    "select ts, x, s " +
                    "from t " +
                    "where s in (" + distinctSymbols + ") " +
                    "latest on ts partition by s" +
                    ")")
                    .noRandomAccess()
                    .expectSize()
                    .returns("min\tmax\n" +
                            "1970-01-11T16:57:53.000000" + suffix + "\t1970-01-12T13:46:05.000000" + suffix + "\n");
        });
    }

    @Test
    public void testLatestBySymbolUnfilteredDoesNotDoFullScan() throws Exception {
        assertMemoryLeak(() -> {
            ff = new TestFilesFacadeImpl() {
                @Override
                public long openRO(LPSZ name) {
                    // Query should not scan the first partition
                    // all the latest values are in the second, third partition
                    if (Utf8s.containsAscii(name, "1970-01-01")) {
                        return -1;
                    }
                    return TestFilesFacadeImpl.INSTANCE.openRO(name);
                }
            };

            execute("create table t as (" +
                    "select " +
                    "x, " +
                    "rnd_symbol('a', 'b', null) s, " +
                    "timestamp_sequence(0, 60*60*1000*1000L)::" + timestampType.getTypeName() + " ts " +
                    "from long_sequence(49)" +
                    ") timestamp(ts) partition by DAY");

            String suffix = getTimestampSuffix(timestampType.getTypeName());
            assertQuery("select ts, x, s from t latest on ts partition by s")
                    .timestamp("ts")
                    .expectSize()
                    .returns("ts\tx\ts\n" +
                            "1970-01-02T22:00:00.000000" + suffix + "\t47\tb\n" +
                            "1970-01-02T23:00:00.000000" + suffix + "\t48\ta\n" +
                            "1970-01-03T00:00:00.000000" + suffix + "\t49\t\n");
        });
    }

    @Test
    public void testLatestBySymbolWithNoNulls() throws Exception {
        assertMemoryLeak(() -> {
            ff = new TestFilesFacadeImpl() {
                @Override
                public long openRO(LPSZ name) {
                    // Query should not scan the first partition
                    // all the latest values are in the second, third partition
                    if (Utf8s.containsAscii(name, "1970-01-01")) {
                        return -1;
                    }
                    return TestFilesFacadeImpl.INSTANCE.openRO(name);
                }
            };

            execute("create table t as (" +
                    "  select " +
                    "    x, " +
                    "    rnd_symbol('a', 'b', 'c', 'd', 'e', 'f') s, " +
                    "    timestamp_sequence(0, 60*60*1000*1000L)::" + timestampType.getTypeName() + " ts " +
                    "  from long_sequence(49)" +
                    ") timestamp(ts) partition by DAY");

            String suffix = getTimestampSuffix(timestampType.getTypeName());
            assertQuery("select ts, x, s from t latest on ts partition by s")
                    .timestamp("ts")
                    .expectSize()
                    .returns("ts\tx\ts\n" +
                            "1970-01-02T17:00:00.000000" + suffix + "\t42\td\n" +
                            "1970-01-02T19:00:00.000000" + suffix + "\t44\te\n" +
                            "1970-01-02T21:00:00.000000" + suffix + "\t46\tc\n" +
                            "1970-01-02T22:00:00.000000" + suffix + "\t47\tb\n" +
                            "1970-01-02T23:00:00.000000" + suffix + "\t48\ta\n" +
                            "1970-01-03T00:00:00.000000" + suffix + "\t49\tf\n");

            assertQuery("select ts, x, s from t latest on ts partition by s order by s desc")
                    .expectSize()
                    .returns("ts\tx\ts\n" +
                            "1970-01-03T00:00:00.000000" + suffix + "\t49\tf\n" +
                            "1970-01-02T19:00:00.000000" + suffix + "\t44\te\n" +
                            "1970-01-02T17:00:00.000000" + suffix + "\t42\td\n" +
                            "1970-01-02T21:00:00.000000" + suffix + "\t46\tc\n" +
                            "1970-01-02T22:00:00.000000" + suffix + "\t47\tb\n" +
                            "1970-01-02T23:00:00.000000" + suffix + "\t48\ta\n");
        });
    }

    @Test
    public void testLatestByValueEmptyTableExcludedValueFilter() throws Exception {
        executeWithRewriteTimestamp(
                "create table a ( sym symbol, ts #TIMESTAMP ) timestamp(ts) partition by day",
                timestampType.getTypeName()
        );
        assertQuery("select sym, ts from a where sym != 'x' latest on ts partition by sym")
                .timestamp("ts")
                .returns("sym\tts\n");
    }

    @Test
    public void testLatestByValueEmptyTableNoFilter() throws Exception {
        executeWithRewriteTimestamp(
                "create table a ( sym symbol, ts #TIMESTAMP ) timestamp(ts) partition by day",
                timestampType.getTypeName()
        );
        assertQuery("select sym, ts from a latest on ts partition by sym")
                .timestamp("ts")
                .returns("sym\tts\n");
    }

    @Test
    public void testLatestByValuesFilteredResolvesSymbol() throws Exception {
        executeWithRewriteTimestamp(
                "create table a ( i int, s symbol, ts #TIMESTAMP ) timestamp(ts)",
                timestampType.getTypeName()
        );
        assertQuery("select s, i, ts " +
                "from a " +
                "where s in (select distinct s from a) " +
                "and s = 'ABC' " +
                "latest on ts partition by s")
                .timestamp("ts")
                .returns("s\ti\tts\n");
    }

    @Test
    public void testLatestByWithDeferredNonExistingSymbolOnNonEmptyTableDoesNotThrowException() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE tab (ts #TIMESTAMP, id SYMBOL, value INT) timestamp (ts) PARTITION BY MONTH;\n", timestampType.getTypeName());
            execute("""
                    insert into tab
                    select dateadd('h', -x::int, now()), rnd_symbol('ap', 'btc'), rnd_int(1,1000,0)
                    from long_sequence(1000);""");

            assertQuery("""
                    with r as (select id, value v from tab where id = 'apc' || rnd_int() LATEST ON ts PARTITION BY id),
                         rr as (select id, value v from tab where id = 'apc' || rnd_int() and ts <= dateadd('d', -7, now())  LATEST ON ts PARTITION BY id)
                            select r.id, r.v, cast((r.v - rr.v) as float) r_1M
                            from r
                            join rr on id
                    """)
                    .noRandomAccess()
                    .returns("id\tv\tr_1M\n");
        });
    }

    @Test
    public void testLatestByWithInAndNotInAllBindVariables() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t as (" +
                    "select rnd_symbol('a', 'b', 'c') s, timestamp_sequence(0, 60*60*1000*1000L)::" + timestampType.getTypeName() + " ts from long_sequence(49)" +
                    ") timestamp(ts) partition by DAY");

            bindVariableService.clear();
            bindVariableService.setStr("sym1", "a");
            bindVariableService.setStr("sym2", "b");
            bindVariableService.setStr("sym3", "b");
            String suffix = getTimestampSuffix(timestampType.getTypeName());
            assertQuery("select ts, s from t " +
                    "where s in (:sym1, :sym2) and s != :sym3 " +
                    "latest on ts partition by s")
                    .timestamp("ts")
                    .expectSize()
                    .returns("ts\ts\n" +
                            "1970-01-02T23:00:00.000000" + suffix + "\ta\n");
        });
    }

    @Test
    public void testLatestByWithInAndNotInAllBindVariablesEmptyResultSet() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t as (" +
                    "select rnd_symbol('a', 'b', 'c') s, timestamp_sequence(0, 60*60*1000*1000L)::" + timestampType.getTypeName() + " ts from long_sequence(49)" +
                    ") timestamp(ts) partition by DAY");

            bindVariableService.clear();
            bindVariableService.setStr("sym1", "a");
            bindVariableService.setStr("sym2", "a");
            assertQuery("select ts, s from t " +
                    "where s = :sym1 and s != :sym2 " +
                    "latest on ts partition by s")
                    .timestamp("ts")
                    .returns("ts\ts\n");
        });
    }

    @Test
    public void testLatestByWithInAndNotInAllBindVariablesIndexed() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t as (" +
                    "select rnd_symbol('a', 'b', 'c') s, timestamp_sequence(0, 60*60*1000*1000L)::" + timestampType.getTypeName() + " ts from long_sequence(49)" +
                    "), index(s) timestamp(ts) partition by DAY");

            bindVariableService.clear();
            bindVariableService.setStr("sym1", "a");
            bindVariableService.setStr("sym2", "b");
            bindVariableService.setStr("sym3", "b");
            String suffix = getTimestampSuffix(timestampType.getTypeName());
            assertQuery("select ts, s from t " +
                    "where s in (:sym1, :sym2) and s != :sym3 " +
                    "latest on ts partition by s")
                    .timestamp("ts")
                    .expectSize()
                    .returns("ts\ts\n" +
                            "1970-01-02T23:00:00.000000" + suffix + "\ta\n");
        });
    }

    @Test
    public void testLatestByWithInAndNotInAllBindVariablesNonEmptyResultSet() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t as (" +
                    "select rnd_symbol('a', 'b', 'c') s, timestamp_sequence(0, 60*60*1000*1000L)::" + timestampType.getTypeName() + " ts from long_sequence(49)" +
                    ") timestamp(ts) partition by DAY");

            bindVariableService.clear();
            bindVariableService.setStr("sym1", "a");
            bindVariableService.setStr("sym2", "b");
            String suffix = getTimestampSuffix(timestampType.getTypeName());
            assertQuery("select ts, s from t " +
                    "where s = :sym1 and s != :sym2 " +
                    "latest on ts partition by s")
                    .timestamp("ts")
                    .returns("ts\ts\n" +
                            "1970-01-02T23:00:00.000000" + suffix + "\ta\n");
        });
    }

    @Test
    public void testLatestByWithInAndNotInBindVariable() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t as (" +
                    "select rnd_symbol('a', 'b', 'c') s, timestamp_sequence(0, 60*60*1000*1000L)::" + timestampType.getTypeName() + " ts from long_sequence(49)" +
                    ") timestamp(ts) partition by DAY");

            bindVariableService.clear();
            bindVariableService.setStr("sym", "c");
            String suffix = getTimestampSuffix(timestampType.getTypeName());
            assertQuery("select ts, s from t " +
                    "where s in ('a', 'b', 'c') and s != :sym " +
                    "latest on ts partition by s")
                    .timestamp("ts")
                    .expectSize()
                    .returns("ts\ts\n" +
                            "1970-01-02T22:00:00.000000" + suffix + "\tb\n" +
                            "1970-01-02T23:00:00.000000" + suffix + "\ta\n");
        });
    }

    @Test
    public void testLatestByWithNotInAllBindVariablesMultipleValues() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t as (" +
                    "select rnd_symbol('a', 'b', 'c') s, timestamp_sequence(0, 60*60*1000*1000L)::" + timestampType.getTypeName() + " ts from long_sequence(49)" +
                    ") timestamp(ts) partition by DAY");

            bindVariableService.clear();
            bindVariableService.setStr("sym1", "d");
            bindVariableService.setStr("sym2", null);
            String suffix = getTimestampSuffix(timestampType.getTypeName());
            assertQuery("select ts, s from t " +
                    "where s not in (:sym1, :sym2) " +
                    "latest on ts partition by s")
                    .timestamp("ts")
                    .expectSize()
                    .returns("ts\ts\n" +
                            "1970-01-02T22:00:00.000000" + suffix + "\tb\n" +
                            "1970-01-02T23:00:00.000000" + suffix + "\ta\n" +
                            "1970-01-03T00:00:00.000000" + suffix + "\tc\n");

            bindVariableService.clear();
            bindVariableService.setStr("sym1", null);
            bindVariableService.setStr("sym2", "a");
            assertQuery("select ts, s from t " +
                    "where s not in (:sym1, :sym2) " +
                    "latest on ts partition by s")
                    .timestamp("ts")
                    .expectSize()
                    .returns("ts\ts\n" +
                            "1970-01-02T22:00:00.000000" + suffix + "\tb\n" +
                            "1970-01-03T00:00:00.000000" + suffix + "\tc\n");
        });
    }

    @Test
    public void testLatestByWithNotInAllBindVariablesMultipleValuesFilter() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t as (" +
                    "select rnd_symbol('a', 'b', 'c') s, rnd_symbol('c', 'd') s2, timestamp_sequence(0, 60*60*1000*1000L)::" + timestampType.getTypeName() + " ts from long_sequence(49)" +
                    ") timestamp(ts) partition by DAY");

            bindVariableService.clear();
            bindVariableService.setStr("sym1", "d");
            bindVariableService.setStr("sym2", null);
            bindVariableService.setStr("sym3", "d");
            String suffix = getTimestampSuffix(timestampType.getTypeName());
            assertQuery("select ts, s from t " +
                    "where s not in (:sym1, :sym2) and s2 = :sym3 " +
                    "latest on ts partition by s")
                    .timestamp("ts")
                    .expectSize()
                    .returns("ts\ts\n" +
                            "1970-01-02T14:00:00.000000" + suffix + "\ta\n" +
                            "1970-01-02T16:00:00.000000" + suffix + "\tb\n" +
                            "1970-01-02T19:00:00.000000" + suffix + "\tc\n");
        });
    }

    @Test
    public void testLatestByWithNotInAllBindVariablesMultipleValuesIndexed() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t as (" +
                    "select rnd_symbol('a', 'b', 'c') s, timestamp_sequence(0, 60*60*1000*1000L)::" + timestampType.getTypeName() + " ts from long_sequence(49)" +
                    "), index(s) timestamp(ts) partition by DAY");

            bindVariableService.clear();
            bindVariableService.setStr("sym1", "d");
            bindVariableService.setStr("sym2", null);
            String suffix = getTimestampSuffix(timestampType.getTypeName());
            assertQuery("select ts, s from t " +
                    "where s not in (:sym1, :sym2) " +
                    "latest on ts partition by s")
                    .timestamp("ts")
                    .expectSize()
                    .returns("ts\ts\n" +
                            "1970-01-02T22:00:00.000000" + suffix + "\tb\n" +
                            "1970-01-02T23:00:00.000000" + suffix + "\ta\n" +
                            "1970-01-03T00:00:00.000000" + suffix + "\tc\n");

            bindVariableService.clear();
            bindVariableService.setStr("sym1", null);
            bindVariableService.setStr("sym2", "a");
            assertQuery("select ts, s from t " +
                    "where s not in (:sym1, :sym2) " +
                    "latest on ts partition by s")
                    .timestamp("ts")
                    .expectSize()
                    .returns("ts\ts\n" +
                            "1970-01-02T22:00:00.000000" + suffix + "\tb\n" +
                            "1970-01-03T00:00:00.000000" + suffix + "\tc\n");
        });
    }

    @Test
    public void testLatestByWithNotInAllBindVariablesMultipleValuesIndexedFilter() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t as (" +
                    "select rnd_symbol('a', 'b', 'c') s, rnd_symbol('c', 'd') s2, timestamp_sequence(0, 60*60*1000*1000L)::" + timestampType.getTypeName() + " ts from long_sequence(49)" +
                    "), index(s), index(s2) timestamp(ts) partition by DAY");

            bindVariableService.clear();
            bindVariableService.setStr("sym1", "d");
            bindVariableService.setStr("sym2", null);
            bindVariableService.setStr("sym3", "d");
            String suffix = getTimestampSuffix(timestampType.getTypeName());
            assertQuery("select ts, s from t " +
                    "where s not in (:sym1, :sym2) and s2 = :sym3 " +
                    "latest on ts partition by s")
                    .timestamp("ts")
                    .expectSize()
                    .returns("ts\ts\n" +
                            "1970-01-02T14:00:00.000000" + suffix + "\ta\n" +
                            "1970-01-02T16:00:00.000000" + suffix + "\tb\n" +
                            "1970-01-02T19:00:00.000000" + suffix + "\tc\n");
        });
    }

    @Test
    public void testLatestByWithNotInAllBindVariablesSingleValue() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t as (" +
                    "select rnd_symbol('a', 'b', 'c') s, timestamp_sequence(0, 60*60*1000*1000L)::" + timestampType.getTypeName() + " ts from long_sequence(49)" +
                    ") timestamp(ts) partition by DAY");

            bindVariableService.clear();
            bindVariableService.setStr("sym", "c");
            String suffix = getTimestampSuffix(timestampType.getTypeName());
            assertQuery("select ts, s from t " +
                    "where s <> :sym " +
                    "latest on ts partition by s")
                    .timestamp("ts")
                    .expectSize()
                    .returns("ts\ts\n" +
                            "1970-01-02T22:00:00.000000" + suffix + "\tb\n" +
                            "1970-01-02T23:00:00.000000" + suffix + "\ta\n");
        });
    }

    @Test
    public void testLatestByWithNotInAllBindVariablesSingleValueIndexed() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t as (" +
                    "select rnd_symbol('a', 'b', 'c') s, timestamp_sequence(0, 60*60*1000*1000L)::" + timestampType.getTypeName() + " ts from long_sequence(49)" +
                    "), index(s) timestamp(ts) partition by DAY");

            bindVariableService.clear();
            bindVariableService.setStr("sym", "c");
            String suffix = getTimestampSuffix(timestampType.getTypeName());
            assertQuery("select ts, s from t " +
                    "where s <> :sym " +
                    "latest on ts partition by s")
                    .timestamp("ts")
                    .expectSize()
                    .returns("ts\ts\n" +
                            "1970-01-02T22:00:00.000000" + suffix + "\tb\n" +
                            "1970-01-02T23:00:00.000000" + suffix + "\ta\n");
        });
    }

    @Test
    public void testLatestByWithStaticNonExistingSymbolOnNonEmptyTableDoesNotThrowException() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab (ts TIMESTAMP, id SYMBOL, value INT) timestamp (ts) PARTITION BY MONTH;\n");
            execute("""
                    insert into tab
                    select dateadd('h', -x::int, now()), rnd_symbol('ap', 'btc'), rnd_int(1,1000,0)
                    from long_sequence(1000);""");

            assertQuery("""
                    with r as (select id, value v from tab where id = 'apc' LATEST ON ts PARTITION BY id),
                         rr as (select id, value v from tab where id = 'apc' and ts <= dateadd('d', -7, now())  LATEST ON ts PARTITION BY id)
                            select r.id, r.v, cast((r.v - rr.v) as float) r_1M
                            from r
                            join rr on id
                    """)
                    .noRandomAccess()
                    .returns("id\tv\tr_1M\n");
        });
    }

    @Test
    public void testLatestByWithSymbolOnEmptyTableDoesNotThrowException() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab (ts TIMESTAMP, id SYMBOL, value INT) timestamp (ts) PARTITION BY MONTH;\n");

            assertQuery("""
                    with r as (select id, value v from tab where id = 'apc' LATEST ON ts PARTITION BY id),
                            rr as (select id, value v from tab where id = 'apc' and ts <= dateadd('d', -7, now())  LATEST ON ts PARTITION BY id)
                            select r.id, r.v, cast((r.v - rr.v) as float) r_1M
                            from r
                            join rr on id
                    """)
                    .noRandomAccess()
                    .returns("id\tv\tr_1M\n");
        });
    }

    @Test
    public void testLatestOnHorizonAndWindowJoinsAppliesToMasterBeforeJoin() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (ts " + timestampType.getTypeName() + ", sym SYMBOL, qty DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE prices (ts " + timestampType.getTypeName() + ", sym SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO trades VALUES
                    ('2000-01-01T00:00:01Z', 'A', 1),
                    ('2000-01-01T00:00:03Z', 'A', 2),
                    ('2000-01-01T00:00:02Z', 'B', 3),
                    ('2000-01-01T00:00:04Z', 'B', 4)
                    """);
            execute("""
                    INSERT INTO prices VALUES
                    ('2000-01-01T00:00:00.5Z', 'A', 100),
                    ('2000-01-01T00:00:02.5Z', 'A', 200),
                    ('2000-01-01T00:00:01.5Z', 'B', 300),
                    ('2000-01-01T00:00:03.5Z', 'B', 400)
                    """);
            final String horizon = "FROM trades t HORIZON JOIN prices p ON (t.sym = p.sym) RANGE FROM 0s TO 0s STEP 1s AS h ";
            assertQuery("SELECT t.sym, t.qty, p.price " + horizon + "LATEST ON ts PARTITION BY sym")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            sym	qty	price
                            A	2.0	200.0
                            B	4.0	400.0
                            """);
            assertQuery("SELECT t.sym, t.qty, p.price " + horizon + "WHERE t.qty < 4 LATEST ON ts PARTITION BY sym")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            sym	qty	price
                            B	3.0	300.0
                            A	2.0	200.0
                            """);
            assertQuery("SELECT t.sym, t.qty, p.price " + horizon + "WHERE t.sym = 'A' LATEST ON ts PARTITION BY sym")
                    .noRandomAccess()
                    .withPlanContaining("""
                                Horizon Join Projection offsets: 1
                                    LatestByValueDeferredFiltered
                                      symbolFilter: sym='A'
                                        Frame backward scan on: trades
                            """)
                    .withBatchPlanContaining("Horizon Join", "Latest By", "filter: sym IN ('A')")
                    .returns("""
                            sym	qty	price
                            A	2.0	200.0
                            """);
            assertQuery("SELECT t.sym, avg(p.price) " + horizon + "WHERE p.price > 0 LATEST ON ts PARTITION BY sym")
                    .fails(121, "WHERE clause of HORIZON JOIN can only reference left-hand side columns");
            final String window = "FROM trades t WINDOW JOIN prices p ON (t.sym = p.sym) RANGE BETWEEN 1 second PRECEDING AND 1 second FOLLOWING ";
            assertQuery("SELECT t.sym, t.qty, sum(p.price) " + window + "EXCLUDE PREVAILING LATEST ON ts PARTITION BY sym")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            sym	qty	sum
                            A	2.0	200.0
                            B	4.0	400.0
                            """);
            assertQuery("SELECT t.sym, t.qty, sum(p.price) " + window + "LATEST ON ts PARTITION BY sym")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            sym	qty	sum
                            A	2.0	300.0
                            B	4.0	700.0
                            """);
            assertQuery("SELECT t.sym, t.qty, sum(p.price) " + window + "EXCLUDE PREVAILING WHERE t.qty < 4 LATEST ON ts PARTITION BY sym")
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("""
                                LatestByDeferredListValuesFiltered
                                  jit: true
                                  filter: qty<4
                                    Frame backward scan on: trades
                            """)
                    .withBatchPlanContaining("Window Join", "Latest By", "filter: qty < 4")
                    .returns("""
                            sym	qty	sum
                            B	3.0	300.0
                            A	2.0	200.0
                            """);
            assertQuery("SELECT t.sym, t.qty, sum(p.price) " + window + "EXCLUDE PREVAILING WHERE p.price > 0 LATEST ON ts PARTITION BY sym")
                    .fails(169, "Invalid column: p.price");
            assertQuery("SELECT t.sym, t.qty, sum(p.price) FROM trades t JOIN trades t2 ON t.sym = t2.sym "
                    + "WINDOW JOIN prices p ON (t.sym = p.sym) RANGE BETWEEN 1 second PRECEDING AND 1 second FOLLOWING "
                    + "EXCLUDE PREVAILING LATEST ON ts PARTITION BY sym")
                    .noRandomAccess()
                    .returns("""
                            sym	qty	sum
                            A	2.0	200.0
                            A	2.0	200.0
                            B	4.0	400.0
                            B	4.0	400.0
                            """);
        });
    }

    @Test
    public void testLatestOnJoinAppliesToLeadingTableBeforeJoin() throws Exception {
        assertMemoryLeak(() -> {
            createLatestJoinTables();
            assertQuery("SELECT pa.id, pb.v FROM pa JOIN pb ON pa.x = pb.k LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Projection       |       |       1 |
                            |* 1 | └─Hash Join      |       |       1 |
                            |  2 |   ├─Latest By    |       |       1 |
                            |  3 |   │ └─Table Scan | pa    |       1 |
                            |  4 |   └─Hash Build   |       |       1 |
                            |  5 |     └─Table Scan | pb    |       1 |
                            -------------------------------------------
                            
                              0 - columns: [pa.id, pb.v]
                              1 - condition: pa.x = pb.k
                              2 - keys: [s]
                                  timestamp: ts
                              3 - order: ts desc
                            """)
                    .withPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: pb.k=pa.x
                                    LatestByDeferredListValuesFiltered
                                        Frame backward scan on: pa
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: pb
                            """)
                    .returns("""
                            id	v
                            4	20
                            """);
            assertQuery("SELECT pa.id, pb.v FROM pa JOIN pb ON pa.y = pb.k LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .returns("""
                            id	v
                            4	20
                            """);
            assertQuery("SELECT pa.id, pb.v FROM pa JOIN pb ON pa.x >= pb.k LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .returns("""
                            id	v
                            2	10
                            2	20
                            2	50
                            4	10
                            4	20
                            """);
            assertQuery("SELECT pa.id, pb.v FROM pa CROSS JOIN pb LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            id	v
                            2	10
                            2	20
                            2	50
                            4	10
                            4	20
                            4	50
                            """);
            assertQuery("SELECT pa.id, pc.w FROM pa ASOF JOIN pc ON pa.x = pc.k LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .expectSize()
                    .withBatchPlan("""
                            ---------------------------------------------------
                            | Id | Operation                | Table | Workers |
                            ---------------------------------------------------
                            |  0 | Projection               |       |       1 |
                            |* 1 | └─Asof Join Frame Lookup |       |       1 |
                            |  2 |   ├─Latest By            |       |       1 |
                            |  3 |   │ └─Table Scan         | pa    |       1 |
                            |  4 |   └─Table Scan           | pc    |       1 |
                            ---------------------------------------------------
                            
                              0 - columns: [pa.id, pc.w]
                              1 - condition: pa.x = pc.k
                              2 - keys: [s]
                                  timestamp: ts
                              3 - order: ts desc
                            """)
                    .withPlan("""
                            SelectedRecord
                                AsOf Join Fast
                                  condition: pc.k=pa.x
                                    LatestByDeferredListValuesFiltered
                                        Frame backward scan on: pa
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: pc
                            """)
                    .returns("""
                            id	w
                            2	700
                            4	200
                            """);
            assertQuery("SELECT pa.id, pc.w FROM pa ASOF JOIN pc LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            id	w
                            2	700
                            4	200
                            """);
            assertQuery("SELECT pa.id, pc.w FROM pa LT JOIN pc ON pa.x = pc.k LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            id	w
                            2	700
                            4	200
                            """);
            assertQuery("SELECT pa.id, pb.v, pc.w FROM pa JOIN pb ON pa.x = pb.k JOIN pc ON pc.k = pb.k LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .returns("""
                            id	v	w
                            4	20	200
                            """);
            assertQuery("SELECT pa.id, pb.v FROM pa JOIN pb ON pa.x = pb.k LATEST ON ts PARTITION BY s, s2")
                    .noRandomAccess()
                    .returns("""
                            id	v
                            1	10
                            3	20
                            4	20
                            """);
            assertQuery("SELECT pa.id, pb.v FROM pa LEFT JOIN pb ON pa.x = pb.k LATEST ON ts PARTITION BY s2")
                    .noRandomAccess()
                    .returns("""
                            id	v
                            3	20
                            4	20
                            """);
            assertQuery("SELECT pa.id, pa.x, pa.y, pa.s, pa.s2, pb.k, pb.v FROM pa JOIN pb ON pa.x = pb.k LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .returns("""
                            id	x	y	s	s2	k	v
                            4	2	2	b	q	2	20
                            """);
            assertQuery("SELECT pa.s, count() FROM pa JOIN pb ON pa.x = pb.k LATEST ON ts PARTITION BY s")
                    .expectSize()
                    .returns("""
                            s	count
                            b	1
                            """);
        });
    }

    @Test
    public void testLatestOnJoinColumnsResolveAgainstLeadingTable() throws Exception {
        assertMemoryLeak(() -> {
            createLatestJoinTables();
            assertQuery("SELECT pa.id, pb.v FROM pb JOIN pa ON pa.x = pb.k LATEST ON ts PARTITION BY s")
                    .fails(60, "Invalid column: ts");
            assertQuery("SELECT pa.id, pc.w FROM pc JOIN pa ON pa.x = pc.k LATEST ON ts PARTITION BY s")
                    .fails(76, "Invalid column: s");
        });
    }

    @Test
    public void testLatestOnJoinImpliedKeyEqualityFiltersAfterLatest() throws Exception {
        assertMemoryLeak(() -> {
            createLatestJoinTables();
            assertQuery("SELECT pa.id, pb.v FROM pa JOIN pb ON pa.x = pb.k AND pa.y = pb.k LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Projection         |       |       1 |
                            |* 1 | └─Hash Join        |       |       1 |
                            |* 2 |   ├─Filter         |       |       1 |
                            |  3 |   │ └─Latest By    |       |       1 |
                            |  4 |   │   └─Table Scan | pa    |       1 |
                            |  5 |   └─Hash Build     |       |       1 |
                            |  6 |     └─Table Scan   | pb    |       1 |
                            ---------------------------------------------
                            
                              0 - columns: [pa.id, pb.v]
                              1 - condition: pa.y = pb.k
                              2 - filter: pa.x = pa.y
                              3 - keys: [s]
                                  timestamp: ts
                              4 - order: ts desc
                            """)
                    .withPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: pb.k=pa.y
                                    Filter filter: x=y
                                        LatestByDeferredListValuesFiltered
                                            Frame backward scan on: pa
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: pb
                            """)
                    .returns("""
                            id	v
                            4	20
                            """);
            assertQuery("SELECT pa.id, pb.v FROM (SELECT * FROM pa LATEST ON ts PARTITION BY s) pa JOIN pb ON pa.x = pb.k AND pa.y = pb.k")
                    .noRandomAccess()
                    .returns("""
                            id	v
                            4	20
                            """);
            assertQuery("SELECT pa.id, pb.v FROM pa JOIN pb ON pa.x = pb.k WHERE pa.y = pb.k LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .returns("""
                            id	v
                            4	20
                            """);
            assertQuery("SELECT pa.id, pb.v FROM pa, pb WHERE pa.x = pb.k AND pa.y = pb.k LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .returns("""
                            id	v
                            4	20
                            """);
            assertQuery("SELECT pa.id, pb.v FROM pa JOIN pb ON pa.x = pb.k AND pa.y = pb.k WHERE pa.id > 1 LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .returns("""
                            id	v
                            4	20
                            """);
            assertQuery("SELECT pa.id, pb.v FROM pa LEFT JOIN pb ON pa.x = pb.k AND pa.y = pb.k LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .returns("""
                            id	v
                            2	null
                            4	20
                            """);
            // pa is the side a RIGHT join NULL-extends, so x = y filters it after LATEST ON, as in the INNER join, and
            // one key joins it; the join returns the rows of pb that match nothing in hash order, which ORDER BY pins
            assertQuery("SELECT pa.id, pb.v FROM pa RIGHT JOIN pb ON pa.x = pb.k AND pa.y = pb.k LATEST ON ts PARTITION BY s ORDER BY pb.v")
                    .withBatchPlan("""
                            -----------------------------------------------
                            | Id | Operation            | Table | Workers |
                            -----------------------------------------------
                            |  0 | Sort                 |       |       1 |
                            |  1 | └─Projection         |       |       1 |
                            |* 2 |   └─Hash Right Join  |       |       1 |
                            |* 3 |     ├─Filter         |       |       1 |
                            |  4 |     │ └─Latest By    |       |       1 |
                            |  5 |     │   └─Table Scan | pa    |       1 |
                            |  6 |     └─Hash Build     |       |       1 |
                            |  7 |       └─Table Scan   | pb    |       1 |
                            -----------------------------------------------
                            
                              0 - keys: [v]
                              1 - columns: [pa.id, pb.v]
                              2 - condition: pa.x = pb.k
                              3 - filter: pa.x = pa.y
                              4 - keys: [s]
                                  timestamp: ts
                              5 - order: ts desc
                            """)
                    .withPlan("""
                            Encode sort
                              keys: [v]
                                SelectedRecord
                                    Hash Right Outer Join Light
                                      condition: pb.k=pa.x
                                        Filter filter: x=y
                                            LatestByDeferredListValuesFiltered
                                                Frame backward scan on: pa
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: pb
                            """)
                    .returns("""
                            id	v
                            null	10
                            4	20
                            null	50
                            """);
            assertQuery("SELECT pa.id, pb.v FROM pa FULL JOIN pb ON pa.x = pb.k AND pa.y = pb.k LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .returns("""
                            id	v
                            2	null
                            4	20
                            null	10
                            null	50
                            """);
            assertQuery("SELECT pa.id, pb.v FROM pa JOIN pb ON pa.y = pb.k AND pa.x = pa.y LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .returns("""
                            id	v
                            1	10
                            4	20
                            """);
            assertQuery("SELECT pa.id, pb.v FROM pa JOIN pb ON pa.y = pb.k WHERE pa.x = pa.y LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Projection       |       |       1 |
                            |* 1 | └─Hash Join      |       |       1 |
                            |  2 |   ├─Latest By    |       |       1 |
                            |* 3 |   │ └─Table Scan | pa    |       1 |
                            |  4 |   └─Hash Build   |       |       1 |
                            |  5 |     └─Table Scan | pb    |       1 |
                            -------------------------------------------
                            
                              0 - columns: [pa.id, pb.v]
                              1 - condition: pa.y = pb.k
                              2 - keys: [s]
                                  timestamp: ts
                              3 - filter: pa.x = pa.y
                                  order: ts desc
                            """)
                    .withPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: pb.k=pa.y
                                    LatestByDeferredListValuesFiltered
                                      jit: true
                                      filter: x=y
                                        Frame backward scan on: pa
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: pb
                            """)
                    .returns("""
                            id	v
                            1	10
                            4	20
                            """);
        });
    }

    @Test
    public void testLatestOnJoinOnConditionsOfForwardAndCommaJoins() throws Exception {
        assertMemoryLeak(() -> {
            createLatestJoinTables();
            // the ON clause of pb reads pc, joined later, so binding collects the join graph again with pb deferred;
            // pa.id < 4 still filters pa before LATEST ON, and only there
            assertQuery("SELECT pa.id, pb.v, pc.w FROM pa JOIN pb ON pb.k = pc.k AND pa.id < 4 JOIN pc ON pc.k = pa.x LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .withPlanContaining("LatestByDeferredListValuesFiltered\n", "filter: id<4\n")
                    .withPlanNotContaining("pa.id<4")
                    .withBatchPlanContaining("Hash Join", "Latest By", "filter: pa.id < 4")
                    .returns("""
                            id\tv\tw
                            3\t20\t200
                            """);
            // the comma group binds its RIGHT JOIN on its own, with no ON clause run before LATEST ON
            assertQuery("""
                    SELECT * FROM (
                        SELECT pa.id, pb.v, pc.w FROM pa, pb RIGHT JOIN pc ON pc.k = pb.k
                        WHERE pa.x = pc.k AND pa.id < 4 LATEST ON ts PARTITION BY s
                    ) ORDER BY id""")
                    .expectSize()
                    .returns("""
                            id\tv\tw
                            2\tnull\t700
                            3\t20\t200
                            """);
        });
    }

    @Test
    public void testLatestOnJoinOnConditions() throws Exception {
        assertMemoryLeak(() -> {
            createLatestJoinTables();
            assertQuery("SELECT pa.id, pb.v FROM pa JOIN pb ON pa.x = pb.k AND pa.id < 4 LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Projection       |       |       1 |
                            |* 1 | └─Hash Join      |       |       1 |
                            |  2 |   ├─Latest By    |       |       1 |
                            |* 3 |   │ └─Table Scan | pa    |       1 |
                            |  4 |   └─Hash Build   |       |       1 |
                            |  5 |     └─Table Scan | pb    |       1 |
                            -------------------------------------------
                            
                              0 - columns: [pa.id, pb.v]
                              1 - condition: pa.x = pb.k
                              2 - keys: [s]
                                  timestamp: ts
                              3 - filter: pa.id < 4
                                  order: ts desc
                            """)
                    .withPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: pb.k=pa.x
                                    LatestByDeferredListValuesFiltered
                                      jit: true
                                      filter: id<4
                                        Frame backward scan on: pa
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: pb
                            """)
                    .returns("""
                            id	v
                            3	20
                            """);
            assertQuery("SELECT pa.id, pb.v FROM pa JOIN pb ON pa.x = pb.k AND pb.v = 10 LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .returns("id\tv\n");
            assertQuery("SELECT pa.id, pb.v FROM pa JOIN pb ON pa.x = pb.k AND pa.id + pb.v < 14 LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .returns("id\tv\n");
            assertQuery("SELECT pa.id, pb.v, pc.w FROM pa JOIN pb ON pa.x = pb.k JOIN pc ON pc.k = pb.k AND pa.id < 4 LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .returns("""
                            id	v	w
                            3	20	200
                            """);
            assertQuery("SELECT pa.id, pb.v, pc.w FROM pa JOIN pb ON pa.x = pb.k AND pa.id < 4 RIGHT JOIN pc ON pc.k = pb.k LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .returns("""
                            id	v	w
                            3	20	200
                            null	null	700
                            null	null	100
                            """);
            // pa.id < 4 drops every row the RIGHT JOIN NULL-extends, so it runs as an INNER JOIN, but pa.id < 4 still
            // filters the rows LATEST ON picked, as the RIGHT JOIN placed it
            assertQuery("SELECT pa.id, pb.v, pc.w FROM pa RIGHT JOIN pb ON pa.x = pb.k JOIN pc ON pc.k = pb.k AND pa.id < 4 LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .withPlanContaining("LatestByDeferredListValuesFiltered\n", "id<4")
                    .withPlanNotContaining("Outer")
                    .withBatchPlanContaining("Hash Join", "Filter", "Latest By", "filter: pa.id < 4")
                    .withBatchPlanNotContaining("Right Join", "Left Join", "Full Join")
                    .returns("id\tv\tw\n");
            assertQuery("SELECT pa.id, pb.v FROM pa LEFT JOIN pb ON pa.x = pb.k AND pa.id < 4 LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .returns("""
                            id	v
                            2	null
                            4	null
                            """);
            assertQuery("SELECT pa.id, pb.v FROM pa RIGHT JOIN pb ON pa.x = pb.k AND pa.id < 4 LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .returns("""
                            id	v
                            null	50
                            null	20
                            null	10
                            """);
        });
    }

    @Test
    public void testLatestOnJoinOverSubQueries() throws Exception {
        assertMemoryLeak(() -> {
            createLatestJoinTables();
            assertQuery("SELECT id, v FROM (SELECT pa.id, pa.s, pa.ts, pb.v FROM pa JOIN pb ON pa.x = pb.k) LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            id	v
                            1	10
                            4	20
                            """);
            assertQuery("SELECT id, v FROM (SELECT pa.id, pa.s, pa.ts, pb.v FROM pa JOIN pb ON pa.x = pb.k) WHERE v = 10 LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            id	v
                            1	10
                            """);
            assertQuery("SELECT t.id, pb.v FROM (SELECT * FROM pa WHERE id > 0) t JOIN pb ON t.x = pb.k LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .returns("""
                            id	v
                            4	20
                            """);
            assertQuery("SELECT t.id, pb.v FROM (SELECT * FROM pa ORDER BY ts) t JOIN pb ON t.x = pb.k LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .returns("""
                            id	v
                            4	20
                            """);
            assertQuery("SELECT t.id, pb.v FROM (SELECT * FROM pa) t JOIN pb ON t.x >= pb.k LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .returns("""
                            id	v
                            2	10
                            2	20
                            2	50
                            4	10
                            4	20
                            """);
            assertQuery("SELECT t.id, pb.v FROM (SELECT * FROM pa) t CROSS JOIN pb LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            id	v
                            2	10
                            2	20
                            2	50
                            4	10
                            4	20
                            4	50
                            """);
        });
    }

    @Test
    public void testLatestOnJoinWhereConditions() throws Exception {
        assertMemoryLeak(() -> {
            createLatestJoinTables();
            assertQuery("SELECT pa.id, pb.v FROM pa JOIN pb ON pa.x = pb.k WHERE pa.id < 4 LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Projection       |       |       1 |
                            |* 1 | └─Hash Join      |       |       1 |
                            |  2 |   ├─Latest By    |       |       1 |
                            |* 3 |   │ └─Table Scan | pa    |       1 |
                            |  4 |   └─Hash Build   |       |       1 |
                            |  5 |     └─Table Scan | pb    |       1 |
                            -------------------------------------------
                            
                              0 - columns: [pa.id, pb.v]
                              1 - condition: pa.x = pb.k
                              2 - keys: [s]
                                  timestamp: ts
                              3 - filter: pa.id < 4
                                  order: ts desc
                            """)
                    .withPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: pb.k=pa.x
                                    LatestByDeferredListValuesFiltered
                                      jit: true
                                      filter: id<4
                                        Frame backward scan on: pa
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: pb
                            """)
                    .returns("""
                            id	v
                            3	20
                            """);
            assertQuery("SELECT pa.id, pb.v FROM pa JOIN pb ON pa.x = pb.k WHERE pb.v = 10 LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Projection       |       |       1 |
                            |* 1 | └─Hash Join      |       |       1 |
                            |  2 |   ├─Latest By    |       |       1 |
                            |  3 |   │ └─Table Scan | pa    |       1 |
                            |  4 |   └─Hash Build   |       |       1 |
                            |* 5 |     └─Table Scan | pb    |       1 |
                            -------------------------------------------
                            
                              0 - columns: [pa.id, pb.v]
                              1 - condition: pa.x = pb.k
                              2 - keys: [s]
                                  timestamp: ts
                              3 - order: ts desc
                              5 - filter: pb.v = 10
                            """)
                    .withPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: pb.k=pa.x
                                    LatestByDeferredListValuesFiltered
                                        Frame backward scan on: pa
                                    Hash
                                        Async JIT Filter workers: 1
                                          filter: v=10
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: pb
                            """)
                    .returns("id\tv\n");
            assertQuery("SELECT pa.id, pb.v FROM pa JOIN pb ON pa.x = pb.k WHERE pb.v < 50 LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .returns("""
                            id	v
                            4	20
                            """);
            assertQuery("SELECT pa.id, pb.v FROM pa JOIN pb ON pa.x = pb.k WHERE pa.id + pb.v < 14 LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .returns("id\tv\n");
            assertQuery("SELECT pa.id, pb.v FROM pa JOIN pb ON pa.x = pb.k WHERE pa.id < 4 AND pb.v = 10 LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .returns("id\tv\n");
            assertQuery("SELECT pa.id, pb.v FROM pa JOIN pb ON pa.x = pb.k WHERE pa.id < 4 OR pb.v = 20 LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .returns("""
                            id	v
                            4	20
                            """);
            assertQuery("SELECT pa.id, pb.v FROM pa JOIN pb ON pa.x = pb.k WHERE 1 = 1 LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .returns("""
                            id	v
                            4	20
                            """);
            assertQuery("SELECT pa.id, pb.v FROM pa JOIN pb ON pa.x = pb.k WHERE pa.s IN ('a', 'b') AND pa.id < 4 LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Projection       |       |       1 |
                            |* 1 | └─Hash Join      |       |       1 |
                            |* 2 |   ├─Latest By    |       |       1 |
                            |* 3 |   │ └─Table Scan | pa    |       1 |
                            |  4 |   └─Hash Build   |       |       1 |
                            |  5 |     └─Table Scan | pb    |       1 |
                            -------------------------------------------
                            
                              0 - columns: [pa.id, pb.v]
                              1 - condition: pa.x = pb.k
                              2 - keys: [s]
                                  timestamp: ts
                                  filter: s IN ('a', 'b')
                              3 - filter: pa.s IN ('a', 'b') AND pa.id < 4
                                  order: ts desc
                            """)
                    .withPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: pb.k=pa.x
                                    LatestByDeferredListValuesFiltered
                                      jit: true
                                      filter: id<4
                                      includedSymbols: ['a','b']
                                        Frame backward scan on: pa
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: pb
                            """)
                    .returns("""
                            id	v
                            3	20
                            """);
            assertQuery("SELECT pa.id, pb.v FROM pa JOIN pb ON pa.x = pb.k WHERE pa.s = 'a' LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Projection       |       |       1 |
                            |* 1 | └─Hash Join      |       |       1 |
                            |* 2 |   ├─Latest By    |       |       1 |
                            |* 3 |   │ └─Table Scan | pa    |       1 |
                            |  4 |   └─Hash Build   |       |       1 |
                            |  5 |     └─Table Scan | pb    |       1 |
                            -------------------------------------------
                            
                              0 - columns: [pa.id, pb.v]
                              1 - condition: pa.x = pb.k
                              2 - keys: [s]
                                  timestamp: ts
                                  filter: s IN ('a')
                              3 - filter: pa.s = 'a'
                                  order: ts desc
                            """)
                    .withPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: pb.k=pa.x
                                    LatestByValueDeferredFiltered
                                      symbolFilter: s='a'
                                        Frame backward scan on: pa
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: pb
                            """)
                    .returns("id\tv\n");
            assertQuery("SELECT pa.id, pb.v FROM pa JOIN pb ON pa.x = pb.k WHERE pa.s = 'b' AND pb.v > 0 LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .returns("""
                            id	v
                            4	20
                            """);
            assertQuery("SELECT pa.id, pb.v FROM pa JOIN pb ON pa.x = pb.k WHERE pa.s IN (SELECT s FROM pa WHERE id = 1) LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .returns("id\tv\n");
            assertQuery("SELECT pa.id, pb.v FROM pa JOIN pb ON pa.x = pb.k WHERE pa.ts > '2024-01-01T00:20:00Z' LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .withPlanContaining("""
                                    LatestByDeferredListValuesFiltered
                                        Interval backward scan on: pa
                            """)
                    .withBatchPlanContaining("Hash Join", "Latest By", "Interval Scan", "order: ts desc")
                    .returns("""
                            id	v
                            4	20
                            """);
            assertQuery("SELECT pa.id, pb.v FROM pa CROSS JOIN pb WHERE pa.id < 4 LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            id	v
                            3	10
                            3	20
                            3	50
                            2	10
                            2	20
                            2	50
                            """);
            assertQuery("SELECT pa.id, pb.v FROM pa CROSS JOIN pb WHERE pb.v = 10 LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .returns("""
                            id	v
                            2	10
                            4	10
                            """);
            assertQuery("SELECT pa.id, pc.w FROM pa ASOF JOIN pc ON pa.x = pc.k WHERE pa.id < 4 LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            id	w
                            3	null
                            2	700
                            """);
            assertQuery("SELECT pa.id, pc.w FROM pa ASOF JOIN pc ON pa.x = pc.k WHERE pc.w = 100 LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .returns("id\tw\n");
        });
    }

    @Test
    public void testLatestOnNonDesignatedColumnOfSubQuery() throws Exception {
        // Rows ascend on ts and descend on ts2, so a key's latest row by ts2 is the first it writes, and by ts the last.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (i INT, s SYMBOL, ts TIMESTAMP, ts2 TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO a VALUES
                    (1, 'x', '2024-01-01', '2024-01-09'),
                    (2, 'x', '2024-01-02', '2024-01-08'),
                    (3, 'y', '2024-01-03', '2024-01-07'),
                    (4, 'y', '2024-01-04', '2024-01-06'),
                    (5, 'z', '2024-01-05', '2024-01-05')
                    """);
            execute("CREATE TABLE b (s2 SYMBOL, v DOUBLE)");
            execute("INSERT INTO b VALUES ('x', 1.0), ('x', 2.0), ('y', 3.0), ('q', 4.0)");
            execute("CREATE TABLE n (i INT, s SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final String latestByTs2 = """
                    s\ti\tts\tts2
                    x\t1\t2024-01-01T00:00:00.000000Z\t2024-01-09T00:00:00.000000Z
                    y\t3\t2024-01-03T00:00:00.000000Z\t2024-01-07T00:00:00.000000Z
                    z\t5\t2024-01-05T00:00:00.000000Z\t2024-01-05T00:00:00.000000Z
                    """;
            final String latestByTs = """
                    s\ti\tts\tts2
                    x\t2\t2024-01-02T00:00:00.000000Z\t2024-01-08T00:00:00.000000Z
                    y\t4\t2024-01-04T00:00:00.000000Z\t2024-01-06T00:00:00.000000Z
                    z\t5\t2024-01-05T00:00:00.000000Z\t2024-01-05T00:00:00.000000Z
                    """;
            assertQuery("SELECT s, i, ts, ts2 FROM (SELECT * FROM a) LATEST ON ts2 PARTITION BY s")
                    .expectSize()
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Latest By    |       |       1 |
                            |  1 | └─Table Scan | a     |       1 |
                            ---------------------------------------
                            
                              0 - keys: [s]
                                  timestamp: ts2
                            """)
                    .withPlan("""
                            LatestBy light order_by_timestamp: false
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: a
                            """)
                    .returns(latestByTs2);
            assertQuery("SELECT ts2, ts, s, i FROM (SELECT * FROM a) LATEST ON ts2 PARTITION BY s")
                    .expectSize()
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Latest By    |       |       1 |
                            |  1 | └─Table Scan | a     |       1 |
                            ---------------------------------------
                            
                              0 - keys: [s]
                                  timestamp: ts2
                            """)
                    .withPlan("""
                            LatestBy light order_by_timestamp: false
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: a
                            """)
                    .returns("""
                            ts2\tts\ts\ti
                            2024-01-09T00:00:00.000000Z\t2024-01-01T00:00:00.000000Z\tx\t1
                            2024-01-07T00:00:00.000000Z\t2024-01-03T00:00:00.000000Z\ty\t3
                            2024-01-05T00:00:00.000000Z\t2024-01-05T00:00:00.000000Z\tz\t5
                            """);
            assertQuery("SELECT s, i, ts, ts2 FROM (SELECT * FROM a) LATEST ON ts PARTITION BY s")
                    .expectSize()
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Latest By    |       |       1 |
                            |  1 | └─Table Scan | a     |       1 |
                            ---------------------------------------
                            
                              0 - keys: [s]
                                  timestamp: ts
                            """)
                    .withPlan("""
                            LatestBy light order_by_timestamp: true
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: a
                            """)
                    .returns(latestByTs);
            assertQuery("SELECT s, i, ts, ts2 FROM (SELECT * FROM a WHERE ts >= '2024-01-01') LATEST ON ts PARTITION BY s")
                    .expectSize()
                    .withBatchPlan("""
                            ------------------------------------------
                            | Id | Operation       | Table | Workers |
                            ------------------------------------------
                            |  0 | Latest By       |       |       1 |
                            |* 1 | └─Interval Scan | a     |       1 |
                            ------------------------------------------
                            
                              0 - keys: [s]
                                  timestamp: ts
                              1 - intervals: ts in [2024-01-01, +inf)
                            """)
                    .withPlan("""
                            LatestBy light order_by_timestamp: true
                                PageFrame
                                    Row forward scan
                                    Interval forward scan on: a
                                      intervals: [("2024-01-01T00:00:00.000000Z","MAX")]
                            """)
                    .returns(latestByTs);
            assertQuery("SELECT s, i, ts, ts2 FROM (SELECT * FROM a) LATEST ON ts2 PARTITION BY s ORDER BY i DESC")
                    .expectSize()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Sort           |       |       1 |
                            |  1 | └─Latest By    |       |       1 |
                            |  2 |   └─Table Scan | a     |       1 |
                            -----------------------------------------
                            
                              0 - keys: [i desc]
                              1 - keys: [s]
                                  timestamp: ts2
                            """)
                    .withPlan("""
                            Encode sort light
                              keys: [i desc]
                                LatestBy light order_by_timestamp: false
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: a
                            """)
                    .returns("""
                            s\ti\tts\tts2
                            z\t5\t2024-01-05T00:00:00.000000Z\t2024-01-05T00:00:00.000000Z
                            y\t3\t2024-01-03T00:00:00.000000Z\t2024-01-07T00:00:00.000000Z
                            x\t1\t2024-01-01T00:00:00.000000Z\t2024-01-09T00:00:00.000000Z
                            """);
            assertQuery("SELECT s, i, ts, ts2 FROM (SELECT * FROM a) LATEST ON ts2 PARTITION BY s LIMIT 1")
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Limit          |       |       1 |
                            |  1 | └─Latest By    |       |       1 |
                            |  2 |   └─Table Scan | a     |       1 |
                            -----------------------------------------
                            
                              0 - limit: 1
                              1 - keys: [s]
                                  timestamp: ts2
                            """)
                    .withPlan("""
                            Limit value: 1 skip-rows-max: 0 take-rows-max: 1
                                LatestBy light order_by_timestamp: false
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: a
                            """)
                    .returns("""
                            s\ti\tts\tts2
                            x\t1\t2024-01-01T00:00:00.000000Z\t2024-01-09T00:00:00.000000Z
                            """);

            assertQuery("WITH c AS (SELECT * FROM a) SELECT s, i, ts, ts2 FROM c LATEST ON ts2 PARTITION BY s")
                    .expectSize()
                    .withPlanContaining("LatestBy light order_by_timestamp: false")
                    .withBatchPlanContaining("Latest By", "timestamp: ts2")
                    .returns(latestByTs2);
            execute("CREATE VIEW av AS (SELECT * FROM a)");
            drainWalAndViewQueues();
            assertQuery("SELECT s, i, ts, ts2 FROM av LATEST ON ts2 PARTITION BY s")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("LatestBy light order_by_timestamp: false")
                    .withBatchPlanContaining("Latest By", "timestamp: ts2")
                    .returns(latestByTs2);

            // A projection that narrows the record and a filter below it keep the scan out of the projection's order.
            final String latestOfFilteredByTs2 = """
                    s\tts2\tts
                    x\t2024-01-08T00:00:00.000000Z\t2024-01-02T00:00:00.000000Z
                    y\t2024-01-07T00:00:00.000000Z\t2024-01-03T00:00:00.000000Z
                    z\t2024-01-05T00:00:00.000000Z\t2024-01-05T00:00:00.000000Z
                    """;
            assertQuery("SELECT s, ts2, ts FROM (SELECT i, s, ts, ts2 FROM a WHERE i > 1) LATEST ON ts2 PARTITION BY s")
                    .expectSize()
                    .withPlanContaining("LatestBy light order_by_timestamp: false")
                    .withBatchPlanContaining("Latest By", "timestamp: ts2")
                    .returns(latestOfFilteredByTs2);

            // An explicit TIMESTAMP over a derived input names the column but does not prove the order of the rows.
            assertQuery("SELECT s, ts2, ts FROM (SELECT i, s, ts, ts2 FROM a WHERE i > 1) TIMESTAMP(ts2) LATEST ON ts2 PARTITION BY s")
                    .expectSize()
                    .withPlanContaining("LatestBy light order_by_timestamp: false")
                    .withBatchPlanContaining("Latest By", "timestamp: ts2")
                    .returns(latestOfFilteredByTs2);
            assertQuery("SELECT s, i, ts, ts2 FROM ((SELECT * FROM a) TIMESTAMP(ts2)) LATEST ON ts2 PARTITION BY s")
                    .expectSize()
                    .withPlanContaining("LatestBy light order_by_timestamp: false")
                    .withBatchPlanContaining("Latest By", "timestamp: ts2")
                    .returns(latestByTs2);

            // SAMPLE BY of the same block buckets on the column LATEST ON names.
            assertQuery("SELECT s, count() FROM (SELECT * FROM a) LATEST ON ts2 PARTITION BY s SAMPLE BY 1d")
                    .expectSize()
                    .withPlanContaining("keys: [s,ts2]")
                    .withBatchPlanContaining("Group By", "Latest By", "timestamp: ts2", "timestamp_floor_utc('1d', ts2")
                    .returns("""
                            s\tcount
                            z\t1
                            y\t1
                            x\t1
                            """);

            // A LATEST BY over a join keeps its input's order, which LATEST ON ts2 leaves undesignated.
            assertQuery("SELECT * FROM (SELECT s, i, ts, ts2 FROM a JOIN b ON s2 = s) LATEST ON ts2 PARTITION BY s")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            s\ti\tts\tts2
                            x\t1\t2024-01-01T00:00:00.000000Z\t2024-01-09T00:00:00.000000Z
                            y\t3\t2024-01-03T00:00:00.000000Z\t2024-01-07T00:00:00.000000Z
                            """);
            assertQuery("SELECT ts2, s, i, ts FROM (SELECT * FROM a UNION ALL SELECT * FROM a) LATEST ON ts2 PARTITION BY s")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            ts2\ts\ti\tts
                            2024-01-09T00:00:00.000000Z\tx\t1\t2024-01-01T00:00:00.000000Z
                            2024-01-07T00:00:00.000000Z\ty\t3\t2024-01-03T00:00:00.000000Z
                            2024-01-05T00:00:00.000000Z\tz\t5\t2024-01-05T00:00:00.000000Z
                            """);

            // The light LATEST BY designates no timestamp for the time series join to read. The batch engine joins on that
            // of x, whichever column chose the rows.
            execute("INSERT INTO n VALUES (1, 'x', '2024-01-01'), (2, 'y', '2024-01-03'), (3, 'y', '2024-01-04'), (4, 'z', '2024-01-06')");
            for (String time : new String[]{"ts", "ts2"}) {
                assertBatchSortsJoinSide(
                        "SELECT * FROM (SELECT * FROM a) x ASOF JOIN n ON (s) LATEST ON " + time + " PARTITION BY s",
                        34,
                        "left side of time series join has no timestamp",
                        "SELECT * FROM ((SELECT * FROM (SELECT * FROM a) LATEST ON " + time + " PARTITION BY s) ORDER BY ts) x ASOF JOIN n ON (s)"
                );
            }
        });
    }

    @Test
    public void testLatestOnOuterJoins() throws Exception {
        assertMemoryLeak(() -> {
            createLatestJoinTables();
            assertQuery("SELECT pa.id, pb.v FROM pa LEFT JOIN pb ON pa.x = pb.k LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .returns("""
                            id	v
                            2	null
                            4	20
                            """);
            assertQuery("SELECT pa.id, pb.v FROM pa LEFT JOIN pb ON pa.x = pb.k WHERE pa.s IN ('a', 'b') LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Projection       |       |       1 |
                            |* 1 | └─Hash Left Join |       |       1 |
                            |* 2 |   ├─Latest By    |       |       1 |
                            |* 3 |   │ └─Table Scan | pa    |       1 |
                            |  4 |   └─Hash Build   |       |       1 |
                            |  5 |     └─Table Scan | pb    |       1 |
                            -------------------------------------------
                            
                              0 - columns: [pa.id, pb.v]
                              1 - condition: pa.x = pb.k
                              2 - keys: [s]
                                  timestamp: ts
                                  filter: s IN ('a', 'b')
                              3 - filter: pa.s IN ('a', 'b')
                                  order: ts desc
                            """)
                    .withPlan("""
                            SelectedRecord
                                Hash Left Outer Join Light
                                  condition: pb.k=pa.x
                                    LatestByDeferredListValuesFiltered
                                      includedSymbols: ['a','b']
                                        Frame backward scan on: pa
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: pb
                            """)
                    .returns("""
                            id	v
                            2	null
                            4	20
                            """);
            assertQuery("SELECT pa.id, pb.v FROM pa LEFT JOIN pb ON pa.x = pb.k WHERE pa.id < 4 LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .returns("""
                            id	v
                            3	20
                            2	null
                            """);
            assertQuery("SELECT pa.id, pb.v FROM pa LEFT JOIN pb ON pa.x = pb.k WHERE pb.v = 10 LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .returns("id\tv\n");
            assertQuery("SELECT pa.id, pb.v FROM pa LEFT JOIN pb ON pa.x = pb.k WHERE pb.v IS NULL LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .returns("""
                            id	v
                            2	null
                            """);
            assertQuery("SELECT pa.id, pb.v FROM pa RIGHT JOIN pb ON pa.x = pb.k LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .withBatchPlan("""
                            --------------------------------------------
                            | Id | Operation         | Table | Workers |
                            --------------------------------------------
                            |  0 | Projection        |       |       1 |
                            |* 1 | └─Hash Right Join |       |       1 |
                            |  2 |   ├─Latest By     |       |       1 |
                            |  3 |   │ └─Table Scan  | pa    |       1 |
                            |  4 |   └─Hash Build    |       |       1 |
                            |  5 |     └─Table Scan  | pb    |       1 |
                            --------------------------------------------
                            
                              0 - columns: [pa.id, pb.v]
                              1 - condition: pa.x = pb.k
                              2 - keys: [s]
                                  timestamp: ts
                              3 - order: ts desc
                            """)
                    .withPlan("""
                            SelectedRecord
                                Hash Right Outer Join Light
                                  condition: pb.k=pa.x
                                    LatestByDeferredListValuesFiltered
                                        Frame backward scan on: pa
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: pb
                            """)
                    .returns("""
                            id	v
                            4	20
                            null	50
                            null	10
                            """);
            assertQuery("SELECT pa.id, pb.v FROM pa RIGHT JOIN pb ON pa.x = pb.k WHERE pa.id < 4 LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .returns("id\tv\n");
            assertQuery("SELECT pa.id, pb.v FROM pa FULL JOIN pb ON pa.x = pb.k LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Projection       |       |       1 |
                            |* 1 | └─Hash Full Join |       |       1 |
                            |  2 |   ├─Latest By    |       |       1 |
                            |  3 |   │ └─Table Scan | pa    |       1 |
                            |  4 |   └─Hash Build   |       |       1 |
                            |  5 |     └─Table Scan | pb    |       1 |
                            -------------------------------------------
                            
                              0 - columns: [pa.id, pb.v]
                              1 - condition: pa.x = pb.k
                              2 - keys: [s]
                                  timestamp: ts
                              3 - order: ts desc
                            """)
                    .withPlan("""
                            SelectedRecord
                                Hash Full Outer Join Light
                                  condition: pb.k=pa.x
                                    LatestByDeferredListValuesFiltered
                                        Frame backward scan on: pa
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: pb
                            """)
                    .returns("""
                            id	v
                            2	null
                            4	20
                            null	50
                            null	10
                            """);
            assertQuery("SELECT pa.id, pb.v FROM pa FULL JOIN pb ON pa.x = pb.k WHERE pa.id < 4 LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .returns("""
                            id	v
                            2	null
                            """);
            assertQuery("SELECT pa.id, pb.v FROM pa RIGHT JOIN pb ON pa.x >= pb.k LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .returns("""
                            id	v
                            2	10
                            4	10
                            2	20
                            4	20
                            2	50
                            """);
            assertQuery("SELECT pa.id, pb.v FROM pa FULL JOIN pb ON pa.x >= pb.k LATEST ON ts PARTITION BY s")
                    .noRandomAccess()
                    .returns("""
                            id	v
                            2	10
                            2	20
                            2	50
                            4	10
                            4	20
                            """);
        });
    }

    @Test
    public void testLatestOnVarchar() throws Exception {
        String suffix = getTimestampSuffix(timestampType.getTypeName());
        assertQuery("t " +
                "where v in ('a', 'b', 'd') and x%2 = 0 " +
                "latest on ts partition by v")
                .ddl("create table t as (" +
                        "select " +
                        "x, " +
                        "rnd_varchar('a', 'b', 'c', null) v, " +
                        "timestamp_sequence(0, 60*60*1000*1000L)::" + timestampType.getTypeName() + " ts " +
                        "from long_sequence(49)" +
                        ") timestamp(ts) partition by DAY")
                .mutateWith("insert into t values (1000, 'd', '1970-01-02T20:00')")
                .timestamp("ts")
                .expectSize()
                .returns("x\tv\tts\n" +
                        "42\tb\t1970-01-02T17:00:00.000000" + suffix + "\n" +
                        "48\ta\t1970-01-02T23:00:00.000000" + suffix + "\n", "x\tv\tts\n" +
                        "42\tb\t1970-01-02T17:00:00.000000" + suffix + "\n" +
                        "1000\td\t1970-01-02T20:00:00.000000" + suffix + "\n" +
                        "48\ta\t1970-01-02T23:00:00.000000" + suffix + "\n");
    }

    @Test
    public void testLatestOnVarcharNonAscii() throws Exception {
        String suffix = getTimestampSuffix(timestampType.getTypeName());
        assertQuery("select * " +
                "from t " +
                "latest on ts partition by v")
                .ddl("create table t as (" +
                        "select " +
                        "x, " +
                        "rnd_varchar('раз', 'два', 'три', null) v, " +
                        "timestamp_sequence(0, 60*60*1000*1000L)::" + timestampType.getTypeName() + " ts " +
                        "from long_sequence(20)" +
                        ") timestamp(ts) partition by DAY")
                .timestamp("ts")
                .expectSize()
                .returns("x\tv\tts\n" +
                        "14\t\t1970-01-01T13:00:00.000000" + suffix + "\n" +
                        "17\tраз\t1970-01-01T16:00:00.000000" + suffix + "\n" +
                        "19\tдва\t1970-01-01T18:00:00.000000" + suffix + "\n" +
                        "20\tтри\t1970-01-01T19:00:00.000000" + suffix + "\n");
    }

    @Test
    public void testLatestWithFilterByDoesNotNeedFullScan() throws Exception {
        assertMemoryLeak(() -> {
            ff = new TestFilesFacadeImpl() {
                @Override
                public long openRO(LPSZ name) {
                    // Query should not scan the first partition
                    // all the latest values are in the second, third partition
                    if (Utf8s.containsAscii(name, "1970-01-01")) {
                        return -1;
                    }
                    return TestFilesFacadeImpl.INSTANCE.openRO(name);
                }
            };

            execute("create table t as (" +
                    "select " +
                    "x, " +
                    "rnd_symbol('a', 'b', null) s, " +
                    "timestamp_sequence(0, 60*60*1000*1000L)::" + timestampType.getTypeName() + " ts " +
                    "from long_sequence(49)" +
                    ") timestamp(ts) partition by DAY");

            String suffix = getTimestampSuffix(timestampType.getTypeName());
            assertQuery("t " +
                    "where s in ('a', 'b') and x%2 = 0 " +
                    "latest on ts partition by s")
                    .timestamp("ts")
                    .expectSize()
                    .returns("x\ts\tts\n" +
                            "44\tb\t1970-01-02T19:00:00.000000" + suffix + "\n" +
                            "48\ta\t1970-01-02T23:00:00.000000" + suffix + "\n");
        });
    }

    @Test
    public void testLatestWithFilterByDoesNotNeedFullScanValueNotInSymbolTable() throws Exception {
        ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                // Query should not scan the first partition
                // all the latest values are in the second, third partition
                if (Utf8s.containsAscii(name, "1970-01-01")) {
                    return -1;
                }
                return TestFilesFacadeImpl.INSTANCE.openRO(name);
            }
        };

        String suffix = getTimestampSuffix(timestampType.getTypeName());
        assertQuery("t " +
                "where s in ('a', 'b', 'c') and x%2 = 0 " +
                "latest on ts partition by s")
                .ddl("create table t as (" +
                        "select " +
                        "x, " +
                        "rnd_symbol('a', 'b', null) s, " +
                        "timestamp_sequence(0, 60*60*1000*1000L)::" + timestampType.getTypeName() + " ts " +
                        "from long_sequence(49)" +
                        ") timestamp(ts) partition by DAY")
                .mutateWith("insert into t values (1000, 'c', '1970-01-02T20:00')")
                .timestamp("ts")
                .expectSize()
                .returns("x\ts\tts\n" +
                        "44\tb\t1970-01-02T19:00:00.000000" + suffix + "\n" +
                        "48\ta\t1970-01-02T23:00:00.000000" + suffix + "\n", "x\ts\tts\n" +
                        "44\tb\t1970-01-02T19:00:00.000000" + suffix + "\n" +
                        "1000\tc\t1970-01-02T20:00:00.000000" + suffix + "\n" +
                        "48\ta\t1970-01-02T23:00:00.000000" + suffix + "\n");
    }

    @Test
    public void testLatestWithJoinIndexed() throws Exception {
        testLatestByWithJoin(true);
    }

    @Test
    public void testLatestWithJoinNonIndexed() throws Exception {
        testLatestByWithJoin(false);
    }

    @Test
    public void testLatestWithNullInSymbolFilterDoesNotDoFullScan() throws Exception {
        assertMemoryLeak(() -> {
            ff = new TestFilesFacadeImpl() {
                @Override
                public long openRO(LPSZ name) {
                    // Query should not scan the first partition
                    // all the latest values are in the second, third partition
                    if (Utf8s.containsAscii(name, "1970-01-01")) {
                        return -1;
                    }
                    return TestFilesFacadeImpl.INSTANCE.openRO(name);
                }
            };

            execute("create table t as (" +
                    "select " +
                    "x, " +
                    "rnd_symbol('a', 'b', null) s, " +
                    "timestamp_sequence(0, 60*60*1000*1000L)::" + timestampType.getTypeName() + " ts " +
                    "from long_sequence(49)" +
                    ") timestamp(ts) partition by DAY");

            String suffix = getTimestampSuffix(timestampType.getTypeName());
            assertQuery("t where s in ('a', null) latest on ts partition by s")
                    .timestamp("ts")
                    .expectSize()
                    .returns("x\ts\tts\n" +
                            "48\ta\t1970-01-02T23:00:00.000000" + suffix + "\n" +
                            "49\t\t1970-01-03T00:00:00.000000" + suffix + "\n");
        });
    }

    @Test
    public void testLatestWithoutSymbolFilterDoesNotDoFullScan() throws Exception {
        assertMemoryLeak(() -> {
            ff = new TestFilesFacadeImpl() {
                @Override
                public long openRO(LPSZ name) {
                    // Query should not scan the first partition
                    // all the latest values are in the second, third partition
                    if (Utf8s.containsAscii(name, "1970-01-01")) {
                        return -1;
                    }
                    return TestFilesFacadeImpl.INSTANCE.openRO(name);
                }
            };

            execute("create table t as (" +
                    "select " +
                    "x, " +
                    "rnd_symbol('a', 'b', null) s, " +
                    "timestamp_sequence(0, 60*60*1000*1000L)::" + timestampType.getTypeName() + " ts " +
                    "from long_sequence(49)" +
                    ") timestamp(ts) partition by DAY");

            String suffix = getTimestampSuffix(timestampType.getTypeName());
            assertQuery("t where x%2 = 1 latest on ts partition by s")
                    .timestamp("ts")
                    .expectSize()
                    .returns("x\ts\tts\n" +
                            "35\ta\t1970-01-02T10:00:00.000000" + suffix + "\n" +
                            "47\tb\t1970-01-02T22:00:00.000000" + suffix + "\n" +
                            "49\t\t1970-01-03T00:00:00.000000" + suffix + "\n");
        });
    }

    @Test
    public void testSymbolInPredicate_singleElement() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE table trades(symbol symbol, side symbol, timestamp #TIMESTAMP) timestamp(timestamp);", timestampType.getTypeName());
            execute("insert into trades VALUES ('BTC', 'buy', 1609459199000000::timestamp);");
            String suffix = getTimestampSuffix(timestampType.getTypeName());
            String expected = "symbol\tside\ttimestamp\n" +
                    "BTC\tbuy\t2020-12-31T23:59:59.000000" + suffix + "\n";
            String query = """
                    SELECT * FROM trades
                    WHERE symbol in ('BTC') and side in 'buy'
                    LATEST ON timestamp PARTITION BY symbol;""";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .returns(expected);
        });
    }

    private void createLatestJoinTables() throws SqlException {
        execute("CREATE TABLE pa (id INT, x INT, y INT, s SYMBOL, s2 SYMBOL, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE pb (k INT, v INT)");
        execute("CREATE TABLE pc (k INT, w INT, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO pa VALUES
                (1, 1, 1, 'a', 'p', '2024-01-01T00:00:00Z'),
                (2, 7, 8, 'a', 'q', '2024-01-01T01:00:00Z'),
                (3, 2, 2, 'b', 'p', '2024-01-01T00:30:00Z'),
                (4, 2, 2, 'b', 'q', '2024-01-01T02:00:00Z')
                """);
        execute("INSERT INTO pb VALUES (1, 10), (2, 20), (5, 50)");
        execute("""
                INSERT INTO pc VALUES
                (1, 100, '2023-12-31T00:00:00Z'),
                (2, 200, '2024-01-01T01:30:00Z'),
                (7, 700, '2024-01-01T00:10:00Z')
                """);
    }

    private String selectDistinctSym() throws SqlException {
        StringSink sink = new StringSink();
        try (RecordCursorFactory factory = select("select distinct s from t order by s limit " + 500)) {
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                final Record record = cursor.getRecord();
                int i = 0;
                while (cursor.hasNext()) {
                    if (i++ > 0) {
                        sink.put(',');
                    }
                    sink.put('\'').put(record.getSymA(0)).put('\'');
                }
            }
        }
        return sink.toString();
    }

    private void testLatestByPartitionBy(String partitionByType, String valueA, String valueB) throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("create table forecasts " +
                    "( when " + partitionByType + ", " +
                    "version #TIMESTAMP, " +
                    "temperature double) timestamp(version) partition by day", timestampType.getTypeName());
            execute("insert into forecasts values " +
                    "  (" + valueA + ", '2020-05-02', 40), " +
                    "  (" + valueA + ", '2020-05-03', 41), " +
                    "  (" + valueA + ", '2020-05-04', 42), " +
                    "  (" + valueB + ", '2020-05-01', 140), " +
                    "  (" + valueB + ", '2020-05-03', 141), " +
                    "  (" + valueB + ", '2020-05-05', 142)"
            );

            String query = "select when, version, temperature from forecasts latest on version partition by when";
            String suffix = getTimestampSuffix(timestampType.getTypeName());
            String expected = "when\tversion\ttemperature\n" +
                    valueA.replaceAll("['#]", "") + "\t2020-05-04T00:00:00.000000" + suffix + "\t42.0\n" +
                    valueB.replaceAll("['#]", "") + "\t2020-05-05T00:00:00.000000" + suffix + "\t142.0\n";

            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("version")
                    .expectSize()
                    .returns(expected);
        });
    }

    private void testLatestByWithJoin(boolean indexed) throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("create table r (symbol symbol, value long, ts #TIMESTAMP)" +
                    (indexed ? ", index(symbol) " : " ") + "timestamp(ts) partition by day", timestampType.getTypeName());
            execute("insert into r values ('xyz', 1, '2022-11-02T01:01:01')");
            executeWithRewriteTimestamp("create table t (symbol symbol, value long, ts #TIMESTAMP)" +
                    (indexed ? ", index(symbol) " : " ") + "timestamp(ts) partition by day", timestampType.getTypeName());
            execute("insert into t values ('xyz', 42, '2022-11-02T01:01:01')");

            String query = """
                    with r as (select symbol, value v from r where symbol = 'xyz' latest on ts partition by symbol),
                     t as (select symbol, value v from t where symbol = 'xyz' latest on ts partition by symbol)
                    select r.symbol, r.v subscribers, t.v followers
                    from r
                    join t on symbol""";
            assertQuery(query)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            symbol\tsubscribers\tfollowers
                            xyz\t1\t42
                            """);
        });
    }

    // Regression: indexed LATEST ON PARTITION BY <symbol> with a residual filter on a second column
    // routes through the index-backed filtered cursor. The bitmap index cursor already returns
    // frame-relative row ids, so the cursor must NOT subtract partitionLo again. When the matched
    // row lands in a page frame with partitionLo > 0 (i.e. a partition large enough to span several
    // page frames), the double subtraction positioned the record partitionLo rows too early and
    // returned a neighbouring row, often belonging to a different partition-by key. Small page
    // frames are forced here so the single partition splits and partitionLo becomes > 0.
    @Test
    public void testLatestByValueIndexedFilteredAcrossPageFrames() throws Exception {
        assertMemoryLeak(() -> {
            sqlExecutionContext.changePageFrameSizes(1, 8);
            try {
                executeWithRewriteTimestamp(
                        "create table tk (sym symbol index, venue symbol index, px double, ts #TIMESTAMP) timestamp(ts)",
                        timestampType.getTypeName()
                );
                execute(
                        "insert into tk select\n" +
                                "  'g' || (x % 4),\n" +
                                "  case when x % 5 = 0 then 'v2' else 'v1' end,\n" +
                                "  x::double,\n" +
                                "  (x * 1_000_000)::" + timestampType.getTypeName() + "\n" +
                                "from long_sequence(200);"
                );
                // Latest 'g2' row on venue 'v1' is the deep ordinal x=198 (px=198), in a frame with partitionLo>0.
                assertQuery("select sym, px from tk " +
                        "where sym = 'g2' and venue = 'v1' latest on ts partition by sym")
                        .returns("""
                                sym\tpx
                                g2\t198.0
                                """);
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testLatestByValuesIndexedFilteredAcrossPageFrames() throws Exception {
        assertMemoryLeak(() -> {
            sqlExecutionContext.changePageFrameSizes(1, 8);
            try {
                executeWithRewriteTimestamp(
                        "create table tk (sym symbol index, venue symbol index, px double, ts #TIMESTAMP) timestamp(ts)",
                        timestampType.getTypeName()
                );
                execute(
                        "insert into tk select\n" +
                                "  'g' || (x % 4),\n" +
                                "  case when x % 5 = 0 then 'v2' else 'v1' end,\n" +
                                "  x::double,\n" +
                                "  (x * 1_000_000)::" + timestampType.getTypeName() + "\n" +
                                "from long_sequence(200);"
                );
                // IN-list drives the multi-value filtered index cursor. Latest per key on venue 'v1':
                // g1 -> x=197 (px=197), g2 -> x=198 (px=198); both deep, so partitionLo>0.
                assertQuery("select sym, px from tk " +
                        "where sym in ('g1', 'g2') and venue = 'v1' latest on ts partition by sym order by sym")
                        .expectSize()
                        .returns("""
                                sym\tpx
                                g1\t197.0
                                g2\t198.0
                                """);
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    // Same fix via the deferred path: a bind-variable key value is a runtime constant, so the query
    // routes through LatestByValueDeferredIndexedFilteredRecordCursorFactory, which delegates to the
    // same LatestByValueIndexedFilteredRecordCursor.
    @Test
    public void testLatestByValueDeferredIndexedFilteredAcrossPageFrames() throws Exception {
        assertMemoryLeak(() -> {
            sqlExecutionContext.changePageFrameSizes(1, 8);
            try {
                executeWithRewriteTimestamp(
                        "create table tk (sym symbol index, venue symbol index, px double, ts #TIMESTAMP) timestamp(ts)",
                        timestampType.getTypeName()
                );
                execute(
                        "insert into tk select\n" +
                                "  'g' || (x % 4),\n" +
                                "  case when x % 5 = 0 then 'v2' else 'v1' end,\n" +
                                "  x::double,\n" +
                                "  (x * 1_000_000)::" + timestampType.getTypeName() + "\n" +
                                "from long_sequence(200);"
                );
                bindVariableService.clear();
                bindVariableService.setStr("targetSym", "g2");
                assertQuery("select sym, px from tk " +
                        "where sym = :targetSym and venue = 'v1' latest on ts partition by sym")
                        .returns("""
                                sym\tpx
                                g2\t198.0
                                """);
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    // Same fix with a column top: 'px' is added after the first batch, so it has columnTop > 0. The
    // matched row sits in a deep page frame (partitionLo > 0) in the post-ALTER region, exercising the
    // interaction between the (fixed) frame-relative positioning and columnTop handling.
    @Test
    public void testLatestByValueIndexedFilteredColumnTopAcrossPageFrames() throws Exception {
        assertMemoryLeak(() -> {
            sqlExecutionContext.changePageFrameSizes(1, 8);
            try {
                executeWithRewriteTimestamp(
                        "create table tk (sym symbol index, venue symbol index, ts #TIMESTAMP) timestamp(ts)",
                        timestampType.getTypeName()
                );
                // First batch (ordinals 1..100), no px column yet.
                execute(
                        "insert into tk select\n" +
                                "  'g' || (x % 4),\n" +
                                "  case when x % 5 = 0 then 'v2' else 'v1' end,\n" +
                                "  (x * 1_000_000)::" + timestampType.getTypeName() + "\n" +
                                "from long_sequence(100);"
                );
                execute("alter table tk add column px double");
                // Second batch (ordinals 101..200) with px set; 100 % 4 == 0 and 100 % 5 == 0 keep the cycles aligned.
                execute(
                        "insert into tk select\n" +
                                "  'g' || ((x + 100) % 4),\n" +
                                "  case when (x + 100) % 5 = 0 then 'v2' else 'v1' end,\n" +
                                "  ((x + 100) * 1_000_000)::" + timestampType.getTypeName() + ",\n" +
                                "  (x + 100)::double\n" +
                                "from long_sequence(100);"
                );
                // Latest 'g2'/'v1' overall is ordinal 198 (post-ALTER, px=198), deep => partitionLo>0, px columnTop=100.
                assertQuery("select sym, px from tk " +
                        "where sym = 'g2' and venue = 'v1' latest on ts partition by sym")
                        .returns("""
                                sym\tpx
                                g2\t198.0
                                """);
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testLatestBySubQueryIndexedFilteredAcrossPageFrames() throws Exception {
        assertMemoryLeak(() -> {
            sqlExecutionContext.changePageFrameSizes(1, 8);
            try {
                executeWithRewriteTimestamp(
                        "create table tk (sym symbol index, venue symbol index, px double, ts #TIMESTAMP) timestamp(ts)",
                        timestampType.getTypeName()
                );
                execute(
                        "insert into tk select\n" +
                                "  'g' || (x % 4),\n" +
                                "  case when x % 5 = 0 then 'v2' else 'v1' end,\n" +
                                "  x::double,\n" +
                                "  (x * 1_000_000)::" + timestampType.getTypeName() + "\n" +
                                "from long_sequence(200);"
                );
                assertQuery("select sym, px from tk " +
                        "where sym in (select list('g1', 'g2') from long_sequence(2)) and venue = 'v1' " +
                        "latest on ts partition by sym order by sym")
                        .expectSize()
                        .returns("""
                                sym\tpx
                                g1\t197.0
                                g2\t198.0
                                """);
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    // Coverage for a not-found element in an indexed IN-list combined with the split-frame setup.
    // 'zzz' is absent from the symbol table, so it resolves to VALUE_NOT_FOUND and is never added to
    // deferredSymbolKeys. keyCount must therefore stay at the count of resolvable keys (g1, g2) so the
    // early exit (found.size() < keyCount) still fires; otherwise the cursor would full-scan. Small page
    // frames force partitionLo > 0 on the matched (deep) rows.
    @Test
    public void testLatestByValuesIndexedFilteredWithNotFoundKeyAcrossPageFrames() throws Exception {
        assertMemoryLeak(() -> {
            sqlExecutionContext.changePageFrameSizes(1, 8);
            try {
                executeWithRewriteTimestamp(
                        "create table tk (sym symbol index, venue symbol index, px double, ts #TIMESTAMP) timestamp(ts)",
                        timestampType.getTypeName()
                );
                execute(
                        "insert into tk select\n" +
                                "  'g' || (x % 4),\n" +
                                "  case when x % 5 = 0 then 'v2' else 'v1' end,\n" +
                                "  x::double,\n" +
                                "  (x * 1_000_000)::" + timestampType.getTypeName() + "\n" +
                                "from long_sequence(200);"
                );
                // 'zzz' is not in the symbol table: it must not inflate keyCount nor change the result.
                assertQuery("select sym, px from tk " +
                        "where sym in ('g1', 'g2', 'zzz') and venue = 'v1' latest on ts partition by sym order by sym")
                        .expectSize()
                        .returns("""
                                sym\tpx
                                g1\t197.0
                                g2\t198.0
                                """);
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    // Same as above but with a NULL element in the IN-list. Unlike the not-found 'zzz' case, the NULL
    // constant resolves to SymbolTable.VALUE_IS_NULL (not VALUE_NOT_FOUND), and toIndexKey(VALUE_IS_NULL)
    // == 0, so it is added to symbolKeys as the null bucket (index key 0). The sym column contains no
    // nulls, so key 0 matches nothing and the result is still (g1, g2). Verifies a NULL key in the
    // IN-list does not corrupt the row positioning under the split-frame setup.
    @Test
    public void testLatestByValuesIndexedFilteredWithNullKeyAcrossPageFrames() throws Exception {
        assertMemoryLeak(() -> {
            sqlExecutionContext.changePageFrameSizes(1, 8);
            try {
                executeWithRewriteTimestamp(
                        "create table tk (sym symbol index, venue symbol index, px double, ts #TIMESTAMP) timestamp(ts)",
                        timestampType.getTypeName()
                );
                execute(
                        "insert into tk select\n" +
                                "  'g' || (x % 4),\n" +
                                "  case when x % 5 = 0 then 'v2' else 'v1' end,\n" +
                                "  x::double,\n" +
                                "  (x * 1_000_000)::" + timestampType.getTypeName() + "\n" +
                                "from long_sequence(200);"
                );
                assertQuery("select sym, px from tk " +
                        "where sym in ('g1', 'g2', null) and venue = 'v1' latest on ts partition by sym order by sym")
                        .expectSize()
                        .returns("""
                                sym\tpx
                                g1\t197.0
                                g2\t198.0
                                """);
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    // Same coverage for the non-filtered indexed cursor (LatestByValuesIndexedRecordCursor): no residual
    // filter, an indexed IN-list with a not-found element, under the split-frame setup.
    @Test
    public void testLatestByValuesIndexedWithNotFoundKeyAcrossPageFrames() throws Exception {
        assertMemoryLeak(() -> {
            sqlExecutionContext.changePageFrameSizes(1, 8);
            try {
                executeWithRewriteTimestamp(
                        "create table tk (sym symbol index, px double, ts #TIMESTAMP) timestamp(ts)",
                        timestampType.getTypeName()
                );
                execute(
                        "insert into tk select\n" +
                                "  'g' || (x % 4),\n" +
                                "  x::double,\n" +
                                "  (x * 1_000_000)::" + timestampType.getTypeName() + "\n" +
                                "from long_sequence(200);"
                );
                assertQuery("select sym, px from tk " +
                        "where sym in ('g1', 'g2', 'zzz') latest on ts partition by sym order by sym")
                        .expectSize()
                        .returns("""
                                sym\tpx
                                g1\t197.0
                                g2\t198.0
                                """);
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testLatestByIndexedDuplicateDeferredKeyDoesNotFullScan() throws Exception {
        assertMemoryLeak(() -> {
            // Fail to open the older partition; the test then fails loudly if the duplicate deferred key
            // makes the cursor scan it after the only unique key was already found in the latest partition.
            ff = failOpenForPartition("1970-01-01");

            executeWithRewriteTimestamp(
                    "create table tk (sym symbol index, px double, ts #TIMESTAMP) timestamp(ts) partition by day",
                    timestampType.getTypeName()
            );
            execute("""
                    insert into tk values
                    ('a', 1.0, '1970-01-01T00:00:00.000000Z'),
                    ('a', 2.0, '1970-01-02T00:00:00.000000Z')
                    """);
            bindVariableService.clear();
            bindVariableService.setStr("sym", "a");

            assertQuery("select sym, px from tk where sym in ('a', :sym) latest on ts partition by sym")
                    .expectSize()
                    .returns("""
                            sym\tpx
                            a\t2.0
                            """);
        });
    }

    @Test
    public void testLatestByIndexedFilteredDuplicateDeferredKeyDoesNotFullScan() throws Exception {
        assertMemoryLeak(() -> {
            // Fail to open the older partition; the test then fails loudly if the duplicate deferred key
            // makes the cursor scan it after the only unique key already passed the residual filter.
            ff = failOpenForPartition("1970-01-01");

            executeWithRewriteTimestamp(
                    "create table tk (sym symbol index, venue symbol, px double, ts #TIMESTAMP) timestamp(ts) partition by day",
                    timestampType.getTypeName()
            );
            execute("""
                    insert into tk values
                    ('a', 'v1', 1.0, '1970-01-01T00:00:00.000000Z'),
                    ('a', 'v1', 2.0, '1970-01-02T00:00:00.000000Z')
                    """);
            bindVariableService.clear();
            bindVariableService.setStr("sym", "a");

            assertQuery("select sym, px from tk " +
                    "where sym in ('a', :sym) and venue = 'v1' latest on ts partition by sym")
                    .expectSize()
                    .returns("""
                            sym\tpx
                            a\t2.0
                            """);
        });
    }

    private void assertAbsentNullSingletonSkipsOlderPartitionsAndReusesFactory(boolean isFiltered) throws Exception {
        ff = failOpenForPartition("2024-01-01");
        for (int form = 0; form < 2; form++) {
            String table = "null_singleton_" + form;
            execute("CREATE TABLE " + table + " (s SYMBOL, v DOUBLE, ts " + timestampType.getTypeName()
                    + ") TIMESTAMP(ts) PARTITION BY DAY");
            String predicate = form == 0 ? "s IS NULL" : "s IN (NULL)";
            // Put the residual before LATEST to exercise the filtered singleton cursor, not an outer filter.
            String query = latestKeyQuery(table, predicate + (isFiltered ? " AND v > 0" : ""), isFiltered);
            assertQuery(query)
                    .withBatchPlanContaining("Latest By", "filter: s IN (null)")
                    .assertsPlanContaining("LatestByValueDeferredFiltered", "symbolFilter: s=null");
            try (RecordCursorFactory factory = select(query)) {
                assertFactory(factory).withContext(sqlExecutionContext).returns("v\n");
                execute("INSERT INTO " + table + " VALUES " + """
                        ('a', 1, '2024-01-01'),
                        ('a', 10, '2024-01-02'),
                        ('b', 20, '2024-01-02')
                        """);
                engine.releaseAllReaders();
                assertFactory(factory).withContext(sqlExecutionContext).returns("v\n");
                execute("INSERT INTO " + table + " VALUES (NULL, 30, '2024-01-03'), (NULL, -31, '2024-01-03')");
                assertFactory(factory).withContext(sqlExecutionContext).returns(isFiltered ? "v\n30.0\n" : "v\n-31.0\n");
                execute("TRUNCATE TABLE " + table);
                assertFactory(factory).withContext(sqlExecutionContext).returns("v\n");
                execute("INSERT INTO " + table + " VALUES (NULL, 40, '2024-01-04')");
                assertFactory(factory).withContext(sqlExecutionContext).returns("v\n40.0\n");
            }
        }
    }

    private void assertRetainedFactoriesFollowTruncate(String table, boolean isCovering, String walMode, String truncate) throws Exception {
        execute("CREATE TABLE " + table + " (g SYMBOL INDEX" + (isCovering ? " TYPE POSTING INCLUDE (v)" : "")
                + ", status SYMBOL, v LONG, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY " + walMode);
        execute("INSERT INTO " + table + " VALUES ('aa', 'target', 10, '2024-01-01T00:00:01Z'), ('bb', 'other', 20, '2024-01-01T00:00:02Z')");
        drainWalQueue();
        final String[] queries = {
                "SELECT v FROM " + table + " WHERE status = 'target' LATEST ON ts PARTITION BY g",
                "SELECT v FROM " + table + " WHERE g = 'aa' LATEST ON ts PARTITION BY g",
                "SELECT v FROM " + table + " WHERE g = 'aa' AND v > 0 LATEST ON ts PARTITION BY g",
                "SELECT v FROM " + table + " WHERE status = 'target' LATEST ON ts PARTITION BY status",
                "SELECT v FROM " + table + " WHERE status = 'target' AND v > 0 LATEST ON ts PARTITION BY status",
                "SELECT v FROM " + table + " WHERE g = 'aa' OR g = 'bb' LATEST ON ts PARTITION BY g",
                "SELECT v FROM " + table + " WHERE g IN ('aa', 'bb') AND v > 0 LATEST ON ts PARTITION BY g",
                "SELECT v FROM " + table + " WHERE g = 'aa'",
                "SELECT v FROM " + table + " WHERE g = 'aa' AND v > 0",
                "SELECT v FROM " + table + " WHERE g IN ('aa', 'bb')",
                "SELECT v FROM " + table + " WHERE status = 'target'",
                "SELECT v FROM " + table + " WHERE g != 'cc'",
                "SELECT v FROM " + table + " WHERE g NOT IN ('cc')",
        };
        final String[] before = {
                "v\n10\n", "v\n10\n", "v\n10\n", "v\n10\n", "v\n10\n", "v\n10\n20\n",
                "v\n10\n20\n", "v\n10\n", "v\n10\n", "v\n10\n20\n", "v\n10\n", "v\n10\n20\n", "v\n10\n20\n",
        };
        final String[] after = {
                "v\n50\n60\n", "v\n50\n", "v\n50\n", "v\n60\n", "v\n60\n", "v\n50\n60\n",
                "v\n50\n60\n", "v\n50\n", "v\n50\n", "v\n50\n60\n", "v\n50\n60\n", "v\n40\n50\n60\n", "v\n40\n50\n60\n",
        };
        final boolean[] isKeyLookup = {false, true, true, false, false, true, true, true, true, true, false, false, false};
        final boolean[] isExcludedKeyLookup = {false, false, false, false, false, false, false, false, false, false, false, true, true};
        final ObjList<RecordCursorFactory> factories = new ObjList<>();
        try {
            for (int i = 0; i < queries.length; i++) {
                if (isCovering && isKeyLookup[i]) {
                    assertQuery(queries[i]).noLeakCheck().inferRandomAccess().sizeMayVary()
                            .withPlanContaining("CoveringIndex")
                            .withBatchPlanContaining("Index Scan", "covering index: g")
                            .returns(before[i]);
                }
                if (isExcludedKeyLookup[i]) {
                    assertQuery(queries[i]).noLeakCheck().inferRandomAccess().sizeMayVary()
                            .withPlanContaining("FilterOnExcludedValues")
                            .withBatchPlanContaining("Frame Scan", "filter: g")
                            .returns(before[i]);
                }
                final RecordCursorFactory factory = select(queries[i]);
                factories.add(factory);
                assertFactory(factory).withContext(sqlExecutionContext).inferRandomAccess().sizeMayVary().returns(before[i]);
            }
            execute(truncate);
            execute("""
                    INSERT INTO %s VALUES
                    ('cc', 'other', 30, '2024-01-01T00:00:03Z'),
                    ('dd', 'other', 40, '2024-01-01T00:00:04Z'),
                    ('aa', 'target', 50, '2024-01-01T00:00:05Z'),
                    ('bb', 'target', 60, '2024-01-01T00:00:06Z')
                    """.formatted(table));
            drainWalQueue();
            for (int i = 0; i < queries.length; i++) {
                assertFactory(factories.getQuick(i)).withContext(sqlExecutionContext).inferRandomAccess().sizeMayVary().returns(after[i]);
            }
        } finally {
            Misc.freeObjList(factories);
        }
    }

    private void assertLatestByEscapedSymbolPredicate(String predicate, String expected) throws Exception {
        final int callerJitMode = sqlExecutionContext.getJitMode();
        try {
            for (int index = 0; index < 2; index++) {
                String table = "escaped_symbols_" + index;
                execute("CREATE TABLE " + table + " (s SYMBOL" + (index == 1 ? " INDEX" : "")
                        + ", v LONG, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY");
                execute("INSERT INTO " + table + " VALUES " + """
                        ('O''Brien', 0, '2024-01-01'),
                        ('O''Brien', 1, '2024-01-02'),
                        ('O''''Brien', 2, '2024-01-02'),
                        ('x', 3, '2024-01-02'),
                        (NULL, 4, '2024-01-02'),
                        ('', 5, '2024-01-02')
                        """);
                for (int mode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_FORCE_SCALAR, SqlJitMode.JIT_MODE_ENABLED}) {
                    sqlExecutionContext.setJitMode(mode);
                    String query = "SELECT s, v FROM " + table + " WHERE (" + predicate + ")";
                    assertQuery(query + " LATEST ON ts PARTITION BY s ORDER BY v")
                            .inferRandomAccess().sizeMayVary().returns(expected);
                    try (RecordCursorFactory factory = select(query + " AND v > 0 LATEST ON ts PARTITION BY s ORDER BY v")) {
                        if (index == 0 && sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH) {
                            // BatchRecordCursorFactory runs native SIMD filters instead of LEGACY JIT, so usesCompiledFilter() is false on BATCH.
                            Assert.assertEquals(JitUtil.isJitSupported() && mode != SqlJitMode.JIT_MODE_DISABLED, factory.usesCompiledFilter());
                        }
                        assertFactory(factory).withContext(sqlExecutionContext)
                                .inferRandomAccess().sizeMayVary().returns(expected);
                    }
                    assertQuery(query + " AND v > 0 ORDER BY v")
                            .inferRandomAccess().sizeMayVary().returns(expected);
                }
            }
        } finally {
            sqlExecutionContext.setJitMode(callerJitMode);
        }
    }

    private void assertLatestKeyFeasibility(String table, String indexClause) throws Exception {
        createLatestKeyFixture(table, indexClause);
        assertLatestKeyPair(table, "s = 'a'", "s = 'a'", "v\n11.0\n");
        assertLatestKeyPair(table, "'a' = s", "'a' = s", "v\n11.0\n");
        assertLatestKeyPair(table, "s IS NULL", "s = NULL", "v\n31.0\n");
        assertLatestKeyPair(table, "NULL = s", "NULL = s", "v\n31.0\n");
        assertLatestKeyPair(table, "s IN ('a', 'b')", "s IN ('a', 'b')", "v\n11.0\n20.0\n");
        assertLatestKeyPair(table, "s = 'a' OR s = 'b'", "s IN ('a', 'b')", "v\n11.0\n20.0\n");
        assertLatestKeyPair(table, "s IN ('a')", "s IN ('a')", "v\n11.0\n");
        assertLatestKeyPair(table, "s IN ('a', 'a')", "s IN ('a', 'a')", "v\n11.0\n");
        assertLatestKeyPair(table, "(s = 'a' OR 'b' = s) OR s = 'é'", "s IN ('a', 'b', 'é')", "v\n11.0\n20.0\n40.0\n");
        assertLatestKeyPair(table, "s = 'a' OR ('b' = s OR s = 'é')", "s IN ('a', 'b', 'é')", "v\n11.0\n20.0\n40.0\n");
        assertLatestKeyPair(table, "s IN ('absent', 'unknown')", "s IN ('absent', 'unknown')", "v\n");
        assertLatestKeyPair(table, "s = 'absent' OR s = 'unknown'", "s IN ('absent', 'unknown')", "v\n");
        assertLatestKeyPair(table, "s = 'a' OR 'a' = s", "s IN ('a', 'a')", "v\n11.0\n");
        assertLatestKeyPair(table, "s IN ('a', NULL)", "s IN ('a', NULL)", "v\n11.0\n31.0\n");
        assertLatestKeyPair(table, "s = 'a' OR s IS NULL", "s IN ('a', NULL)", "v\n11.0\n31.0\n");
        assertLatestKeyPair(table, "s IN (NULL)", "s IN (NULL)", "v\n31.0\n");
        assertLatestKeyPair(table, "NULL = s OR s = NULL", "s IN (NULL)", "s IN (NULL, NULL)", "v\n31.0\n");
        for (int form = 0; form < 3; form++) {
            String key = "missing" + form;
            String predicate = switch (form) {
                case 0 -> "s = '" + key + "'";
                case 1 -> "s IN ('a', '" + key + "')";
                default -> "s = 'a' OR s = '" + key + "'";
            };
            String pushedPredicate = form == 2 ? "s IN ('a', '" + key + "')" : predicate;
            try (
                    RecordCursorFactory wrapped = select(latestKeyQuery(table, predicate, false));
                    RecordCursorFactory pushed = select(latestKeyQuery(table, pushedPredicate, true))
            ) {
                String before = form == 0 ? "v\n" : "v\n11.0\n";
                assertFactory(wrapped).withContext(sqlExecutionContext).inferRandomAccess().sizeMayVary().returns(before);
                assertFactory(pushed).withContext(sqlExecutionContext).inferRandomAccess().sizeMayVary().returns(before);
                execute("INSERT INTO " + table + " VALUES ('" + key + "', 50, '2024-01-04')");
                String after = form == 0 ? "v\n50.0\n" : "v\n11.0\n50.0\n";
                assertFactory(wrapped).withContext(sqlExecutionContext).inferRandomAccess().sizeMayVary().returns(after);
                assertFactory(pushed).withContext(sqlExecutionContext).inferRandomAccess().sizeMayVary().returns(after);
            }
        }
    }

    private void assertLatestKeyPair(String table, String predicate, String pushedPredicate, String expected) throws Exception {
        assertLatestKeyPair(table, predicate, pushedPredicate, pushedPredicate, expected);
    }

    private void assertLatestKeyPair(String table, String predicate, String legacyPushedPredicate, String batchPushedPredicate, String expected) throws Exception {
        final String legacyPushed = latestKeyQuery(table, legacyPushedPredicate, true);
        final String batchPushed = latestKeyQuery(table, batchPushedPredicate, true);
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        final String expectedLegacyPlan;
        final String expectedBatchPlan;
        try {
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            printSql("EXPLAIN " + legacyPushed);
            expectedLegacyPlan = sink.toString().substring("QUERY PLAN\n".length());
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            printSql("EXPLAIN " + batchPushed);
            expectedBatchPlan = sink.toString().substring("QUERY PLAN\n".length());
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
        // Compare to the existing requested-key path, not a particular resolved/deferred factory name.
        assertQuery(latestKeyQuery(table, predicate, false))
                .withPlan(expectedLegacyPlan)
                .withBatchPlan(expectedBatchPlan)
                .inferRandomAccess().sizeMayVary().returns(expected);
        assertQuery(legacyPushed).inferRandomAccess().sizeMayVary().returns(expected);
    }

    private void assertLatestKeyRejectedModel(String query, String expected) throws Exception {
        assertQuery(query).withPlanContaining("Filter filter:")
                .withPlanNotContaining("includedSymbols:", "symbolFilter:")
                .withBatchPlanContaining("Latest By", "filter:")
                .withBatchPlanNotContaining("Index Scan")
                .inferRandomAccess().sizeMayVary().returns(expected);
    }

    private void assertLatestKeyRejectedPredicate(String predicate, String expected) throws Exception {
        assertQuery(latestKeyQuery("rejected", predicate, false))
                .withPlanContaining("Filter filter:", "LatestByDeferredListValuesFiltered")
                .withPlanNotContaining("includedSymbols:", "symbolFilter:")
                .withBatchPlanContaining("Latest By", "Table Scan", "filter:")
                .withBatchPlanNotContaining("Index Scan")
                .sizeMayVary().returns(expected);
    }

    private void assertLatestKeyWithinFallback(boolean isWithinOptimised) throws Exception {
        setProperty(PropertyKey.QUERY_WITHIN_LATEST_BY_OPTIMISATION_ENABLED, Boolean.toString(isWithinOptimised));
        assertMemoryLeak(() -> {
            Assert.assertEquals(isWithinOptimised, configuration.useWithinLatestByOptimisation());
            execute("CREATE TABLE geo (s SYMBOL INDEX, v DOUBLE, g GEOHASH(8c), ts "
                    + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO geo VALUES
                    ('a', 1, #46swgj10, '2024-01-01'),
                    ('b', 2, #46swgj10, '2024-01-01'),
                    ('a', 3, #46swgj12, '2024-01-02')
                    """);
            String query = "SELECT v FROM (SELECT s, v FROM geo WHERE g WITHIN (#46swgj10) LATEST ON ts PARTITION BY s) WHERE s = 'a'";
            // These tests switch configuration. A pooled generator retains WITHIN scratch state
            // after EXPLAIN when the next test disables the setting; keep this compiler local.
            try (SqlCompiler compiler = new SqlCompilerImpl(engine)) {
                assertQuery(query).withCompiler(compiler).returns(isWithinOptimised ? "v\n" : "v\n1.0\n");
                if (isWithinOptimised) {
                    assertQuery(query).withCompiler(compiler).noLeakCheck()
                            .withBatchPlanContaining("Filter", "filter: s = 'a'", "Latest By", "Index Scan")
                            .assertsPlanContaining("Filter filter: s='a'");
                } else {
                    assertQuery(query).withCompiler(compiler).noLeakCheck()
                            .withBatchPlanContaining("Latest By", "Index Scan", "keys: s = 'a'")
                            .withBatchPlanNotContaining("Filter")
                            .assertsPlanContaining("Filter filter: s='a'");
                }
            }
            // without a WITHIN below it, the batch engine reads only the latest row of the key under either setting
            assertQuery("SELECT v FROM (SELECT s, v FROM geo WHERE v < 3 LATEST ON ts PARTITION BY s) WHERE s = 'a'")
                    .noLeakCheck()
                    .withBatchPlanContaining("keys: s = 'a'").withBatchPlanNotContaining("Filter")
                    .returns("v\n1.0\n");
        });
    }

    private void createLatestKeyFixture(String table, String indexClause) throws SqlException {
        execute("CREATE TABLE " + table + " (s SYMBOL" + indexClause
                + ", v DOUBLE, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY");
        execute("INSERT INTO " + table + " VALUES " + """
                ('a', 1, '2024-01-01'),
                ('b', 2, '2024-01-01'),
                (NULL, 3, '2024-01-01'),
                ('a', 10, '2024-01-02'),
                ('a', 11, '2024-01-02'),
                ('b', 20, '2024-01-02'),
                (NULL, 30, '2024-01-02'),
                (NULL, 31, '2024-01-02'),
                ('é', 40, '2024-01-02'),
                ('other', 99, '2024-01-03')
                """);
    }

    private static String latestKeyQuery(String table, String predicate, boolean isPushed) {
        return isPushed
                ? "SELECT v FROM " + table + " WHERE " + predicate + " LATEST ON ts PARTITION BY s"
                : "SELECT v FROM (SELECT s, v FROM " + table + " LATEST ON ts PARTITION BY s) WHERE " + predicate;
    }

    private static void setLatestKeyBind(BindVariableService service, boolean isVarchar, boolean isNamed, String value) throws SqlException {
        if (isVarchar) {
            Utf8String utf8 = value == null ? null : new Utf8String(value);
            if (isNamed) {
                service.setVarchar("key", utf8);
            } else {
                service.setVarchar(0, utf8);
            }
        } else if (isNamed) {
            service.setStr("key", value);
        } else {
            service.setStr(0, value);
        }
    }

    // A FilesFacade whose openRO fails for any file under the named partition. Used to prove an indexed
    // LATEST ON cursor short-circuits before opening (and thus reading) an older partition once every key
    // has already been resolved in a newer one.
    private static TestFilesFacadeImpl failOpenForPartition(String partition) {
        return new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (Utf8s.containsAscii(name, partition)) {
                    return -1;
                }
                return TestFilesFacadeImpl.INSTANCE.openRO(name);
            }
        };
    }

}
