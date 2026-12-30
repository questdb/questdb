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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.TextPlanSink;
import io.questdb.jit.JitUtil;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

public class JitFilterTest extends AbstractCairoTest {
    @BeforeClass
    public static void setUpStatic() throws Exception {
        configurationFactory = AsyncFilterConstructionFault.CONFIGURATION_FACTORY;
        AbstractCairoTest.setUpStatic();
    }

    @Test
    public void testAggregateStealsJitFilterAndParameters() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            bindVariableService.setInt(0, 0);
            assertModes("SELECT l,sum(i) FROM lp_filter WHERE i>$1 GROUP BY l ORDER BY l", true);
            assertModes("SELECT sum(i),count() FROM lp_filter WHERE b", true);
            final int oldMode = sqlExecutionContext.getJitMode();
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                try (RecordCursorFactory factory = compiler.compile("SELECT l,sum(i) FROM lp_filter WHERE b GROUP BY l", sqlExecutionContext).getRecordCursorFactory()) {
                    final TextPlanSink plan = new TextPlanSink();
                    plan.of(factory, sqlExecutionContext);
                    Assert.assertTrue(plan.getSink().toString(), plan.getSink().toString().contains(JitUtil.isJitSupported() ? "Async JIT Group By" : "Async Group By"));
                }
            } finally {
                sqlExecutionContext.setJitMode(oldMode);
            }
        });
    }

    @Test
    public void testAsyncConstructionFailureReleasesAndCompilerRecovers() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            final int oldMode = sqlExecutionContext.getJitMode();
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                AsyncFilterConstructionFault.arm(CairoException.nonCritical().put("logical async constructor failure"));
                try {
                    final CairoException failure = Assert.assertThrows(CairoException.class,
                            () -> compiler.compile("SELECT id FROM lp_filter WHERE i>0", sqlExecutionContext));
                    Assert.assertTrue(failure.getFlyweightMessage().toString().contains("logical async constructor failure"));
                } finally {
                    AsyncFilterConstructionFault.disarm();
                }
                try (RecordCursorFactory recovered = compiler.compile("SELECT id FROM lp_filter WHERE b", sqlExecutionContext).getRecordCursorFactory()) {
                    assertRowsOnly(recovered, "id\n3\n4\n5\n");
                }
            } finally {
                sqlExecutionContext.setJitMode(oldMode);
            }
        });
    }

    @Test
    public void testBooleanNumericOverflowAndNullJitParity() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            final ObjList<String> predicates = new ObjList<>();
            predicates.add("b");
            predicates.add("not b");
            predicates.add("i>0");
            predicates.add("i+1<0");
            predicates.add("i*2>l");
            predicates.add("i=f");
            predicates.add("i>f");
            predicates.add("f+1.0>f");
            predicates.add("d>=9007199254740992.0");
            predicates.add("i=null");
            predicates.add("f=null");
            predicates.add("label=null");
            predicates.add("b and i>0");
            predicates.add("b or i<0");
            for (int i = 0, n = predicates.size(); i < n; i++) {
                assertModes("SELECT id FROM lp_filter WHERE " + predicates.getQuick(i), true);
            }
        });
    }

    @Test
    public void testFilterOnBooleanColumnsNamedLikeComparisonOperators() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE k_eq (\"=\" BOOLEAN, \"!=\" BOOLEAN, x INT)");
            execute("""
                    INSERT INTO k_eq VALUES (true, false, 1), (true, false, 2),
                    (false, true, 3), (false, true, 4), (false, false, 5)""");
            // Windows file names cannot contain < or >, so column files for "<>", "<", ">=", ">" cannot exist there.
            final boolean hasAngleBracketColumns = !Os.isWindows();
            if (hasAngleBracketColumns) {
                execute("CREATE TABLE k (\"=\" BOOLEAN, \"!=\" BOOLEAN, \"<>\" BOOLEAN, \"<\" BOOLEAN, \">=\" BOOLEAN, x INT)");
                execute("""
                        INSERT INTO k VALUES (true, false, true, false, true, 1), (true, false, false, true, false, 2),
                        (false, true, false, false, true, 3), (false, true, false, true, false, 4), (false, false, true, false, false, 5)""");
                execute("CREATE TABLE g (\"<>\" BOOLEAN, \">\" BOOLEAN, x INT)");
                execute("INSERT INTO g VALUES (true, true, 1), (false, false, 2)");
                execute("CREATE TABLE le (\"<=\" BOOLEAN, \">\" BOOLEAN, x INT)");
                execute("INSERT INTO le VALUES (true, true, 1), (false, true, 2), (true, false, 3)");
            }
            final int oldMode = sqlExecutionContext.getJitMode();
            try {
                for (int mode = SqlJitMode.JIT_MODE_DISABLED; mode >= SqlJitMode.JIT_MODE_ENABLED; mode--) {
                    sqlExecutionContext.setJitMode(mode);
                    assertRows("SELECT x FROM k_eq WHERE \"=\"", 1, 2);
                    assertRows("SELECT x FROM k_eq WHERE \"!=\"", 3, 4);
                    assertRows("SELECT x FROM k_eq WHERE NOT (\"=\" OR x > 10)", 3, 4, 5);
                    assertRows("SELECT x FROM k_eq WHERE NOT (\"!=\" OR x > 10)", 1, 2, 5);
                    if (hasAngleBracketColumns) {
                        assertRows("SELECT x FROM k WHERE \"<>\"", 1, 5);
                        assertRows("SELECT x FROM k WHERE \"=\"", 1, 2);
                        assertRows("SELECT x FROM k WHERE \"!=\"", 3, 4);
                        assertRows("SELECT x FROM k WHERE x > 0 AND \"<>\"", 1, 5);
                        assertRows("SELECT x FROM k WHERE NOT (\"=\" OR x > 10)", 3, 4, 5);
                        assertRows("SELECT x FROM k WHERE NOT (\"<\" OR x > 10)", 1, 3, 5);
                        assertRows("SELECT x FROM k WHERE NOT (\">=\" OR x > 10)", 2, 4, 5);
                        assertRows("SELECT x FROM k WHERE NOT (\"!=\" OR x > 10)", 1, 2, 5);
                        assertRows("SELECT x FROM g WHERE NOT (\"<>\" AND x > 0)", 2);
                        assertRows("SELECT x FROM g WHERE NOT (\">\" AND x > 0)", 2);
                        assertRows("SELECT x FROM k WHERE NOT \"<>\"", 2, 3, 4);
                        assertRows("SELECT x FROM k WHERE k.\"<>\"", 1, 5);
                        assertRows("SELECT x FROM le WHERE NOT (\"<=\" OR x > 10)", 2);
                        assertRows("SELECT x FROM le WHERE NOT \"<=\"", 2);
                        assertRows("SELECT x FROM le WHERE NOT \">\"", 3);
                        assertRows("SELECT x FROM le WHERE NOT le.\"<=\"", 2);
                    }
                }
            } finally {
                sqlExecutionContext.setJitMode(oldMode);
            }
        });
    }

    @Test
    public void testFilterOnBooleanColumnsNamedLikeLogicalOperators() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE w (\"and\" BOOLEAN, \"or\" BOOLEAN, \"not\" BOOLEAN, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO w VALUES (true, false, true, 1, '2024-01-01'), (false, true, false, 2, '2024-01-02')");
            final int oldMode = sqlExecutionContext.getJitMode();
            try {
                for (int mode = SqlJitMode.JIT_MODE_DISABLED; mode >= SqlJitMode.JIT_MODE_ENABLED; mode--) {
                    sqlExecutionContext.setJitMode(mode);
                    assertRows("SELECT x FROM w WHERE \"and\"", 1);
                    assertRows("SELECT x FROM w WHERE \"or\"", 2);
                    assertRows("SELECT x FROM w WHERE \"not\"", 1);
                    assertRows("SELECT x FROM w WHERE ts > '2023' AND \"and\"", 1);
                    assertRows("SELECT x FROM w WHERE \"or\" AND x > 1", 2);
                    assertRows("SELECT x FROM w WHERE \"and\" = true", 1);
                    assertRows("SELECT x FROM w WHERE NOT \"and\"", 2);
                    assertRows("SELECT x FROM w WHERE NOT \"or\"", 1);
                    assertRows("SELECT x FROM w WHERE NOT \"not\"", 2);
                }
            } finally {
                sqlExecutionContext.setJitMode(oldMode);
            }
        });
    }

    @Test
    public void testFilterOnColumnNamedAndOverSubQueriesAndJoins() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tb (k INT, \"and\" BOOLEAN)");
            execute("INSERT INTO tb VALUES (1, true), (2, false)");
            execute("CREATE TABLE tj (k INT)");
            execute("INSERT INTO tj VALUES (1), (2)");
            execute("CREATE VIEW v AS (SELECT a.* FROM tb a JOIN tj b ON a.k = b.k)");
            drainWalAndViewQueues();
            final String[] oneRowQueries = {
                    "SELECT count(*) FROM tb WHERE \"and\"",
                    "SELECT count(*) FROM (SELECT * FROM tb) x WHERE x.\"and\"",
                    "SELECT count(*) FROM (SELECT a.* FROM tb a JOIN tj b ON a.k = b.k) x WHERE x.\"and\"",
                    "SELECT count(*) FROM (SELECT a.* FROM tb a LEFT JOIN tj b ON a.k = b.k) x WHERE x.\"and\"",
                    "SELECT count(*) FROM (SELECT a.* FROM tb a JOIN tj b ON a.k = b.k) x WHERE x.\"and\" AND x.k > 0",
                    "WITH x AS (SELECT a.* FROM tb a JOIN tj b ON a.k = b.k) SELECT count(*) FROM x WHERE x.\"and\"",
                    "SELECT count(*) FROM v WHERE v.\"and\"",
                    "SELECT count(*) FROM (SELECT k, \"and\" AS flag FROM tb) x WHERE x.flag",
                    "SELECT count(*) FROM tb a JOIN tj b ON a.k = b.k AND \"and\""
            };
            final int oldMode = sqlExecutionContext.getJitMode();
            try {
                for (int mode = SqlJitMode.JIT_MODE_DISABLED; mode >= SqlJitMode.JIT_MODE_ENABLED; mode--) {
                    sqlExecutionContext.setJitMode(mode);
                    for (String query : oneRowQueries) {
                        assertQuery(query).noLeakCheck().inferRandomAccess().expectSize().returns("count\n1\n");
                    }
                    assertQuery("SELECT count(*) FROM (SELECT a.* FROM tb a CROSS JOIN tj b) x WHERE x.\"and\"").noLeakCheck().inferRandomAccess().expectSize().returns("count\n2\n");
                }
            } finally {
                sqlExecutionContext.setJitMode(oldMode);
            }
        });
    }

    @Test
    public void testFilterOnConstantFoldedFromColumn() throws Exception {
        // The binder folds the operand to NULL, but the JIT compiles the call it was folded from, which reads d or e. A
        // Parquet frame decodes only the columns of the filter, and the first rows precede e. A comparison with NULL is
        // false, except <>.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE folded AS (
                        SELECT x::INT k, x::DOUBLE d, (x % 7)::SYMBOL s, timestamp_sequence('2024-01-01', 1_000_000) ts
                        FROM long_sequence(1_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("ALTER TABLE folded ADD COLUMN e DOUBLE");
            execute("""
                    INSERT INTO folded
                    SELECT (x + 1_000)::INT, (x + 1_000)::DOUBLE, ((x + 1_000) % 7)::SYMBOL,
                        timestamp_sequence('2024-01-01T12', 1_000_000), (x + 1_000)::DOUBLE
                    FROM long_sequence(10)
                    """);
            execute("INSERT INTO folded VALUES (2_000, 2000.0, '5', '2024-01-02', 2000.0)");
            final int oldMode = sqlExecutionContext.getJitMode();
            try {
                for (boolean isParquet : new boolean[]{false, true}) {
                    if (isParquet) {
                        execute("ALTER TABLE folded CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
                    }
                    for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_FORCE_SCALAR, SqlJitMode.JIT_MODE_DISABLED}) {
                        sqlExecutionContext.setJitMode(jitMode);
                        // the binder folds the AND to false
                        assertRowsOnly("SELECT k, d, e FROM folded WHERE (e > 0 AND 1 = 2) = (k > 2)", "k\td\te\n1\t1.0\tnull\n2\t2.0\tnull\n");
                        for (String folded : new String[]{"(d + null)", "(null - d)", "((d + null) * 2)", "(-(d + null))", "(e + null)", "(e * null)"}) {
                            assertRowsOnly("SELECT k, d, e FROM folded WHERE k < " + folded, "k\td\te\n");
                            assertRowsOnly("SELECT k, d, e FROM folded WHERE k < " + folded + " OR k < 3", "k\td\te\n1\t1.0\tnull\n2\t2.0\tnull\n");
                            assertRowsOnly("SELECT k, d, e FROM folded WHERE k <> " + folded + " AND k < 3", "k\td\te\n1\t1.0\tnull\n2\t2.0\tnull\n");
                            assertRowsOnly("SELECT k FROM folded WHERE k < " + folded + " OR k < 3", "k\n1\n2\n");
                            assertRowsOnly("SELECT k, d, e FROM folded WHERE s = '2' AND k > 1_000 AND k <> " + folded, "k\td\te\n1003\t1003.0\t1003.0\n1010\t1010.0\t1010.0\n");
                            assertRowsOnly("SELECT count() c FROM folded WHERE k < " + folded + " OR k > 1_008", "c\n3\n");
                            assertRowsOnly("SELECT s, count() c, max(d) d, max(e) e FROM folded WHERE k < " + folded + " OR k > 1_008 ORDER BY s", """
                                    s\tc\td\te
                                    1\t1\t1009.0\t1009.0
                                    2\t1\t1010.0\t1010.0
                                    5\t1\t2000.0\t2000.0
                                    """);
                            assertRowsOnly("SELECT s, k, d, e FROM folded WHERE k < " + folded + " OR k > 1_005 LATEST ON ts PARTITION BY s ORDER BY s", """
                                    s\tk\td\te
                                    0\t1008\t1008.0\t1008.0
                                    1\t1009\t1009.0\t1009.0
                                    2\t1010\t1010.0\t1010.0
                                    5\t2000\t2000.0\t2000.0
                                    6\t1007\t1007.0\t1007.0
                                    """);
                        }
                    }
                }
                sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                assertQuery("SELECT k, d FROM folded WHERE k < (d + null)")
                        .noLeakCheck()
                        .assertsPlanContaining(JitUtil.isJitSupported() ? "Async JIT Filter" : "Async Filter");
            } finally {
                sqlExecutionContext.setJitMode(oldMode);
            }
        });
    }

    @Test
    public void testIntervalInJitParityForDateAndTimestamps() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (k INT, dt DATE, tm TIMESTAMP, tn TIMESTAMP_NS, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO x VALUES
                    (1, '2024-01-02T12:00:00.000Z', '2024-01-02T12:00:00.000000Z', '2024-01-02T12:00:00.000000000Z', '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-02T00:00:00.000Z', '2024-01-02T00:00:00.000000Z', '2024-01-02T00:00:00.000000000Z', '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-03T00:00:00.000Z', '2024-01-03T00:00:00.000000Z', '2024-01-03T00:00:00.000000000Z', '2024-01-01T02:00:00.000000Z')
                    """);
            final int oldMode = sqlExecutionContext.getJitMode();
            try {
                for (int mode = SqlJitMode.JIT_MODE_DISABLED; mode >= SqlJitMode.JIT_MODE_ENABLED; mode--) {
                    sqlExecutionContext.setJitMode(mode);
                    assertQuery("SELECT k FROM x WHERE dt IN ('2024-01-02')").noLeakCheck().returns("k\n1\n2\n");
                    assertQuery("SELECT k FROM x WHERE dt IN '2024-01-02'").noLeakCheck().returns("k\n1\n2\n");
                    assertQuery("SELECT k FROM x WHERE dt IN ('2024-01')").noLeakCheck().returns("k\n1\n2\n3\n");
                    assertQuery("SELECT k FROM x WHERE dt NOT IN ('2024-01-02')").noLeakCheck().returns("k\n3\n");
                    assertQuery("SELECT k FROM x WHERE dt IN ('2024-01-02', '2024-01-03')").noLeakCheck().returns("k\n2\n3\n");
                    assertQuery("SELECT k FROM x WHERE dt NOT IN ('2024-01-02', '2024-01-03')").noLeakCheck().returns("k\n1\n");
                }
            } finally {
                sqlExecutionContext.setJitMode(oldMode);
            }
            final String[] keys = {"dt", "tm", "tn"};
            for (String key : keys) {
                assertModes("SELECT k FROM x WHERE " + key + " IN ('2024-01-02')", true);
                assertModes("SELECT k FROM x WHERE " + key + " IN '2024-01-02'", true);
                assertModes("SELECT k FROM x WHERE " + key + " IN ('2024-01')", true);
                assertModes("SELECT k FROM x WHERE " + key + " NOT IN ('2024-01-02')", true);
                assertModes("SELECT k FROM x WHERE " + key + " IN ('2024-01-02') AND k > 0", true);
                assertModes("SELECT k FROM x WHERE " + key + " IN ('2024-01-02') OR k < 0", true);
                assertModes("SELECT k FROM x WHERE " + key + " IN ('2024-01-02', '2024-01-03')", true);
                assertModes("SELECT k FROM x WHERE " + key + " IN ('2024-01-02', '2024-01-03', '2024-01-05')", true);
                assertModes("SELECT k FROM x WHERE " + key + " NOT IN ('2024-01-02', '2024-01-03')", true);
                assertModes("SELECT k FROM x WHERE " + key + " NOT IN ('2024-01-02', '2024-01-03', '2024-01-05')", true);
            }
        });
    }

    @Test
    public void testJitFactorySurvivesCompilerResetAndRebindsParameters() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            final int oldMode = sqlExecutionContext.getJitMode();
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
            RecordCursorFactory retained = null;
            try {
                bindVariableService.setInt(0, 0);
                try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                    retained = compiler.compile("SELECT id FROM lp_filter WHERE i>$1", sqlExecutionContext).getRecordCursorFactory();
                    try (RecordCursorFactory ignored = compiler.compile("SELECT label FROM lp_filter WHERE b", sqlExecutionContext).getRecordCursorFactory()) {
                        Assert.assertNotNull(ignored);
                    }
                }
                Assert.assertEquals(JitUtil.isJitSupported(), retained.usesCompiledFilter());
                assertRowsOnly(retained, "id\n3\n4\n5\n");
                bindVariableService.setInt(0, 16777217);
                assertRowsOnly(retained, "id\n4\n");
            } finally {
                Misc.free(retained);
                sqlExecutionContext.setJitMode(oldMode);
            }
        });
    }

    @Test
    public void testRuntimeConstantGateAndJitFallbacks() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            assertModes("SELECT id FROM lp_filter WHERE nullif(i,0)>0", false);
            assertModes("SELECT id FROM lp_filter WHERE label='a'", false);
            assertModes("SELECT id FROM lp_filter WHERE ts<'2020-01-01T00:00:00.000000001Z'", true);
            assertModes("SELECT id FROM lp_filter WHERE ts<'2020-01-01T00:00:00.000001Z'", true);
            bindVariableService.setBoolean(0, true);
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                try (RecordCursorFactory factory = compiler.compile("SELECT id FROM lp_filter WHERE $1", sqlExecutionContext).getRecordCursorFactory()) {
                    assertRowsOnly(factory, "id\n1\n2\n3\n4\n5\n6\n");
                    bindVariableService.setBoolean(0, false);
                    assertRowsOnly(factory, "id\n");
                }
            }
        });
    }

    private void assertModes(String sql, boolean isJitEligible) throws Exception {
        final int oldMode = sqlExecutionContext.getJitMode();
        final boolean wasParallel = sqlExecutionContext.isParallelFilterEnabled();
        sqlExecutionContext.setParallelFilterEnabled(true);
        try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
            final String expected;
            try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory();
                 RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                final StringSink sink = new StringSink();
                CursorPrinter.println(cursor, factory.getMetadata(), sink, true, false);
                expected = sink.toString();
            }
            for (int mode = SqlJitMode.JIT_MODE_DISABLED; mode >= SqlJitMode.JIT_MODE_ENABLED; mode--) {
                sqlExecutionContext.setJitMode(mode);
                try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                    Assert.assertEquals(sql, mode != SqlJitMode.JIT_MODE_DISABLED && isJitEligible && JitUtil.isJitSupported(), factory.usesCompiledFilter());
                    assertRowsOnly(factory, expected);
                }
            }
        } finally {
            sqlExecutionContext.setJitMode(oldMode);
            sqlExecutionContext.setParallelFilterEnabled(wasParallel);
        }
    }

    private void assertRows(String sql, int... xs) throws Exception {
        final StringBuilder expected = new StringBuilder("x\n");
        for (int x : xs) {
            expected.append(x).append('\n');
        }
        assertQuery(sql).noLeakCheck().returns(expected);
    }

    private void createRows() throws Exception {
        execute("CREATE TABLE lp_filter(id INT,i INT,l LONG,f FLOAT,d DOUBLE,b BOOLEAN,label STRING,ts TIMESTAMP)");
        execute("""
                INSERT INTO lp_filter VALUES
                (1,null,null,null,null,false,null,null),
                (2,0,0,0,0,false,'b','2020-01-01T00:00:00Z'),
                (3,1,1,1,1,true,'a','2020-01-01T00:00:00.000001Z'),
                (4,2147483647,2147483647,16777216,16777217,true,'a','2020-01-01T00:00:00.000002Z'),
                (5,16777217,9007199254740993,16777216,9007199254740992,true,'b','2020-01-01T00:00:00.000003Z'),
                (6,-2,-2,-2,-2,false,'b','2020-01-01T00:00:00.000004Z')
                """);
    }
}
