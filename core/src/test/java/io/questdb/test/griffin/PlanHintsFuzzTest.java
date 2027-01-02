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
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.str.StringSink;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * Random joins of up to four tables, with random hints that steer their plans: no hint changes the rows that the batch
 * engine returns, or fails a query, and neither does computing a sub-query that the statement holds twice only once.
 * Plain unhinted execution on the batch engine gives the baseline rows for each generated query, supplemented by an
 * independently computed Java reference check over the generated tables.
 * <p>
 * The keys are few and often NULL, so each joins many rows, and the values add up without rounding. The
 * {@code questdb.fuzz.plan.hints.queries} property sets the number of queries.
 */
public class PlanHintsFuzzTest extends AbstractBatchPlanTest {
    private static final String[] AGGREGATES = {
            "count(*)", "count(%s.v)", "sum(%s.v)", "sum(%s.d)", "min(%s.v)", "max(%s.d)", "max(%s.s)", "avg(%s.v)", "sum(%s.v + 1)", "count(DISTINCT %s.v)",
            "sum(%s.v) FILTER (WHERE %s.id > 9)", "min(%s.y)", "count(%s.y)", "sum(%s.v * %s.k)"
    };
    private static final Log LOG = LogFactory.getLog(PlanHintsFuzzTest.class);
    private static final int TABLE_COUNT = 4;
    private static final String[] WINDOW_AGGREGATES = {"count(*)", "avg(v)", "max(v)", "min(v)", "sum(d)", "max(id)", "min(j)", "max(s)", "count(DISTINCT v)"};
    /**
     * The name of the table or the CTE that each input reads.
     */
    private final ObjList<String> sources = new ObjList<>();
    private String cte;
    private String from;
    private boolean hasGroupings;
    private int inputCount;
    /**
     * Whether a sub-query that the use_window hint names has a condition of its own.
     */
    private boolean isWindowedFiltered;
    /**
     * Whether a sub-query that the use_window hint names has no grouping column.
     */
    private boolean isWindowedKeyless;
    private Rnd rnd;
    private String where;
    /**
     * The names of the sub-queries that windows may compute, as the use_window hint has them.
     */
    private String windowed;

    @Test
    public void testRandomQueries() throws Exception {
        rnd = TestUtils.generateRandom(LOG);
        final int queryCount = Integer.getInteger("questdb.fuzz.plan.hints.queries", 400);
        assertMemoryLeak(() -> {
            final String expectedF0F1 = createTables();
            final String refJoin = " count(*), sum(t0.v) FROM f0 t0 JOIN f1 t1 ON t0.k = t1.k";
            TestUtils.assertEquals(expectedF0F1, batchRows("SELECT" + refJoin));
            TestUtils.assertEquals(expectedF0F1, batchRows("SELECT /*+ leading(t1 t0) place_group_by(t0) runtime_filter */" + refJoin));
            int shaped = 0;
            int grouped = 0;
            int shared = 0;
            int windows = 0;
            int filteredWindows = 0;
            int keylessWindows = 0;
            int runtimeFilters = 0;
            int queryEngineHints = 0;
            int readModeHints = 0;
            int computed = 0;
            int failed = 0;
            for (int i = 0; i < queryCount; i++) {
                generateJoin();
                final String select = generateSelect();
                final String sql = cte + "SELECT " + select;
                final String expected = sortedRows(QueryEngine.BATCH, sql);
                if (expected == null) {
                    // batch engine fails the query, whatever its hints are
                    failed++;
                    continue;
                }
                if (rnd.nextInt(5) == 0) {
                    // Verify query_engine(legacy) switches from BATCH context cleanly when LEGACY supports the query
                    final String legacyHinted = cte + "SELECT /*+ query_engine(legacy) */ " + select;
                    try {
                        final String legacyPlan = explain(QueryEngine.BATCH, legacyHinted);
                        Assert.assertFalse(legacyHinted + '\n' + legacyPlan, legacyPlan.contains("| Operation"));
                        queryEngineHints++;
                    } catch (SqlException ignored) {
                        // LEGACY does not support all generated batch-only shapes
                    }
                }
                final String plainPlan = explain(QueryEngine.BATCH, sql);
                shared += plainPlan.contains("Shared Read #") ? 1 : 0;
                computed += plainPlan.contains(" AS key") ? 1 : 0;
                for (int k = 0; k < 3; k++) {
                    final String leading = rnd.nextInt(3) > 0 ? "leading(" + generateShape() + ") " : "";
                    final String groupBy = rnd.nextInt(3) > 0 ? "place_group_by(" + generateNames() + ") " : "";
                    final String window = windowed.isEmpty() || rnd.nextInt(3) == 0 ? "" : "use_window(" + windowed + ") ";
                    final String rf = generateRuntimeFilterHint();
                    final boolean useEngineHint = rnd.nextInt(4) == 0;
                    final String qe = useEngineHint ? "query_engine(batch) " : "";
                    final String rm = generateReadModeHint();
                    final String hinted = cte + "SELECT /*+ " + qe + rm + leading + groupBy + window + rf + "*/ " + select;
                    // When query_engine(batch) is present, start from LEGACY context to prove the hint switches engines cleanly
                    final QueryEngine callerEngine = useEngineHint ? QueryEngine.LEGACY : QueryEngine.BATCH;
                    final String actual = sortedRows(callerEngine, hinted);
                    final String plan = explain(callerEngine, hinted);
                    Assert.assertEquals(hinted + '\n' + plan, expected, actual);
                    if (useEngineHint) {
                        Assert.assertTrue(hinted + '\n' + plan, plan.contains("| Operation"));
                        queryEngineHints++;
                    }
                    if (!rm.isEmpty() && !plan.contains("- read_mode(")) {
                        readModeHints++;
                    }
                    shaped += leading.contains(" (") && !plan.contains("- leading(") ? 1 : 0;
                    grouped += !groupBy.isEmpty() && select.contains("GROUP BY") && !plan.contains("- place_group_by(") ? 1 : 0;
                    runtimeFilters += !rf.isEmpty() && !plan.contains("- runtime_filter(") ? 1 : 0;
                    if (!window.isEmpty() && !plan.contains("- use_window(")) {
                        windows++;
                        filteredWindows += isWindowedFiltered ? 1 : 0;
                        keylessWindows += isWindowedKeyless ? 1 : 0;
                    }
                }
            }
            LOG.info().$("queries [count=").$(queryCount).$(", failed=").$(failed).$(", shaped=").$(shaped).$(", grouped=").$(grouped)
                    .$(", windows=").$(windows).$(", filteredWindows=").$(filteredWindows).$(", keylessWindows=").$(keylessWindows)
                    .$(", runtimeFilters=").$(runtimeFilters).$(", queryEngineHints=").$(queryEngineHints).$(", readModeHints=").$(readModeHints)
                    .$(", shared=").$(shared).$(", computed=").$(computed).I$();
            if (queryCount >= 400) {
                // the queries reach each rewrite
                Assert.assertTrue("shaped " + shaped, shaped > 20);
                Assert.assertTrue("grouped " + grouped, grouped > 20);
                Assert.assertTrue("windows " + windows, windows > 5);
                Assert.assertTrue("filteredWindows " + filteredWindows, filteredWindows > 5);
                Assert.assertTrue("keylessWindows " + keylessWindows, keylessWindows > 5);
                Assert.assertTrue("runtimeFilters " + runtimeFilters, runtimeFilters > 20);
                Assert.assertTrue("queryEngineHints " + queryEngineHints, queryEngineHints > 50);
                Assert.assertTrue("readModeHints " + readModeHints, readModeHints > 50);
                Assert.assertTrue("shared " + shared, shared > 5);
                Assert.assertTrue("computed " + computed, computed > 20);
                Assert.assertTrue("failed " + failed, failed < queryCount / 10);
            }
        });
    }

    private String alias() {
        return "t" + rnd.nextInt(inputCount);
    }

    private String createTables() throws SqlException {
        final int[][] keys = new int[2][];
        final long[][] vals = new long[2][];
        for (int i = 0; i < TABLE_COUNT; i++) {
            execute("CREATE TABLE f" + i + " (id INT, k INT, j INT, y SYMBOL, v LONG, d DECIMAL(18, 2), s VARCHAR)");
            final StringSink insert = new StringSink();
            insert.put("INSERT INTO f").put(i).put(" VALUES ");
            final int n = 5 + rnd.nextInt(20);
            if (i < 2) {
                keys[i] = new int[n];
                vals[i] = new long[n];
            }
            for (int row = 0; row < n; row++) {
                final String kVal = value(5);
                final String jVal = value(3);
                final String yVal = quoted(4);
                final String vVal = value(100);
                final String dVal = rnd.nextInt(6) == 0 ? "NULL" : rnd.nextInt(100) + ".25m";
                final String sVal = quoted(9);
                if (i < 2) {
                    keys[i][row] = "NULL".equals(kVal) ? Numbers.INT_NULL : Integer.parseInt(kVal);
                    vals[i][row] = "NULL".equals(vVal) ? Numbers.LONG_NULL : Long.parseLong(vVal);
                }
                insert.put(row > 0 ? ", (" : "(").put(row).put(", ").put(kVal).put(", ").put(jVal).put(", ").put(yVal)
                        .put(", ").put(vVal).put(", ").put(dVal).put(", ").put(sVal).put(')');
            }
            execute(insert);
        }
        long count = 0;
        long sumV = 0;
        boolean hasNonNullV = false;
        for (int i = 0; i < keys[0].length; i++) {
            for (int j = 0; j < keys[1].length; j++) {
                if (keys[0][i] == keys[1][j]) {
                    count++;
                    if (vals[0][i] != Numbers.LONG_NULL) {
                        sumV += vals[0][i];
                        hasNonNullV = true;
                    }
                }
            }
        }
        return "count\tsum\n" + count + '\t' + (hasNonNullV ? sumV : "null") + '\n';
    }

    private String filter(String alias) {
        return switch (rnd.nextInt(6)) {
            case 0 -> alias + ".id < " + (4 + rnd.nextInt(16));
            case 1 -> alias + ".v > " + rnd.nextInt(60);
            case 2 -> alias + ".y <> 'x1'";
            case 3 -> "(" + alias + ".k = " + rnd.nextInt(5) + " OR " + alias() + ".v < 50)";
            case 4 -> alias + ".j IS NOT NULL";
            default -> alias + ".id + " + alias() + ".id < " + (10 + rnd.nextInt(20));
        };
    }

    /**
     * The FROM clause, the condition and the CTE that some of the inputs read.
     */
    private void generateJoin() {
        inputCount = 2 + rnd.nextInt(3);
        windowed = "";
        hasGroupings = false;
        isWindowedFiltered = false;
        isWindowedKeyless = false;
        sources.clear();
        cte = "";
        final int table = rnd.nextInt(TABLE_COUNT);
        if (rnd.nextInt(3) == 0) {
            cte = "WITH g AS (SELECT max(id) id, k, " + (rnd.nextBoolean() ? "j" : "count(*)::INT j") + ", max(y) y, sum(v) v, sum(d) d, min(s) s FROM f" + table
                    + (rnd.nextBoolean() ? " WHERE id > 2" : "") + " GROUP BY k" + (rnd.nextBoolean() ? "" : ", j") + ") ";
            // a query reads the column whichever way the CTE computes it
            cte = cte.contains("count(*)") ? cte.replace(", j)", ")") : cte.replace("GROUP BY k)", "GROUP BY k, j)");
        }
        final StringSink sql = new StringSink();
        final StringSink conditions = new StringSink();
        for (int i = 0; i < inputCount; i++) {
            final String source = cte.isEmpty() || rnd.nextInt(3) == 0 ? "f" + rnd.nextInt(TABLE_COUNT) : "g";
            sources.add(source);
            final String name = rnd.nextInt(4) == 0 ? "(SELECT id, k, j, y, v, d, s FROM " + source + ")" : source;
            final String alias = "t" + i;
            if (i == 0) {
                sql.put(name).put(' ').put(alias);
                continue;
            }
            final String other = "t" + rnd.nextInt(i);
            final String another = "t" + rnd.nextInt(i);
            String condition = switch (rnd.nextInt(12)) {
                case 0 -> alias + ".j = " + other + ".j";
                case 1 -> alias + ".y = " + other + ".y";
                case 2 -> alias + ".k = " + other + ".k AND " + alias + ".j = " + other + ".j";
                case 3 -> alias + ".id = " + other + ".id";
                case 4 -> alias + ".k + 1 = " + other + ".k";
                case 5 -> alias + ".k = " + other + ".j + " + another + ".j";
                case 6 -> alias + ".j = coalesce(" + other + ".k, " + another + ".j, 1)";
                case 7 ->
                        alias + ".id % 4 = " + other + ".k - " + another + ".j AND " + alias + ".y = " + another + ".y";
                default -> alias + ".k = " + other + ".k";
            };
            switch (rnd.nextInt(8)) {
                case 0, 1 -> {
                    if (rnd.nextInt(4) == 0) {
                        condition += " AND " + alias + ".v > " + other + ".v";
                    } else if (rnd.nextInt(4) == 0) {
                        condition += " AND " + other + ".id < 12";
                    }
                    sql.put(" LEFT JOIN ").put(name).put(' ').put(alias).put(" ON ").put(condition);
                }
                case 2 ->
                        sql.put(rnd.nextInt(3) == 0 ? " FULL JOIN " : " RIGHT JOIN ").put(name).put(' ').put(alias).put(" ON ").put(condition);
                case 3 -> {
                    sql.put(" CROSS JOIN ").put(name).put(' ').put(alias);
                    conditions.put(conditions.isEmpty() ? "" : " AND ").put(condition);
                }
                default -> sql.put(" JOIN ").put(name).put(' ').put(alias).put(" ON ").put(condition);
            }
        }
        for (int i = rnd.nextInt(3); i > 0; i--) {
            conditions.put(conditions.isEmpty() ? "" : " AND ").put(filter(alias()));
        }
        if (rnd.nextInt(4) == 0) {
            // the rows of a table against the average of the rows with their key
            final String alias = alias();
            conditions.put(conditions.isEmpty() ? "" : " AND ").put(alias).put(".v ").put(rnd.nextBoolean() ? "<" : ">=").put(" (SELECT /*+ qb_name(q) */ ")
                    .put(rnd.nextBoolean() ? "avg" : "max").put("(v) FROM ").put(sourceOf(alias)).put(" WHERE ").put(rnd.nextInt(4) == 0 ? groupCondition() + " AND " : "").put("k = ").put(alias).put(".k");
            // or of the rows whose key is a value of this row, or of two
            conditions.put(switch (rnd.nextInt(6)) {
                case 0 -> " + 1)";
                case 1 -> " - " + alias() + ".j)";
                default -> ")";
            });
            windowed = "@q";
        } else if (rnd.nextInt(3) == 0) {
            // the rows of a table next to two groupings of them, each of which joins the table or the grouping before it
            final String alias = alias();
            windowed = rnd.nextInt(3) > 0 ? "@q @p" : rnd.nextBoolean() ? "@q" : "@p";
            hasGroupings = true;
            String joined = alias;
            for (String grouping : new String[]{"q", "p"}) {
                final boolean isKeyed = rnd.nextInt(3) > 0;
                String condition = "";
                switch (rnd.nextInt(4)) {
                    case 0 -> condition = groupCondition();
                    case 1 -> {
                        condition = "id < 15";
                        // the window needs the join to have it too
                        conditions.put(conditions.isEmpty() ? "" : " AND ").put(alias).put(".id < 15");
                    }
                    default -> {
                    }
                }
                sql.put(!isKeyed ? " CROSS" : rnd.nextBoolean() ? " LEFT" : "").put(" JOIN (SELECT /*+ qb_name(").put(grouping).put(") */ ").put(isKeyed ? "k, " : "")
                        .put(windowAggregate()).put(" m, ").put(windowAggregate()).put(" n FROM ").put(sourceOf(alias))
                        .put(condition.isEmpty() ? "" : " WHERE ").put(condition).put(isKeyed ? " GROUP BY k" : "")
                        .put(isKeyed && rnd.nextInt(4) == 0 ? " HAVING max(v) > 40" : "").put(") ").put(grouping);
                if (isKeyed) {
                    sql.put(" ON ").put(grouping).put(".k = ").put(joined).put(".k");
                    joined = rnd.nextBoolean() ? grouping : alias;
                }
                if (windowed.contains(grouping)) {
                    isWindowedFiltered |= !condition.isEmpty();
                    isWindowedKeyless |= !isKeyed;
                }
            }
        }
        if (!cte.isEmpty() && rnd.nextInt(3) == 0) {
            conditions.put(conditions.isEmpty() ? "" : " AND ").put(alias()).put(".v >= (SELECT ").put(rnd.nextBoolean() ? "avg" : "min").put("(v) FROM g)");
        }
        from = sql.toString();
        where = conditions.isEmpty() ? "" : " WHERE " + conditions;
    }

    private String generateNames() {
        final StringSink names = new StringSink();
        for (int i = 0; i < inputCount; i++) {
            if (rnd.nextBoolean()) {
                names.put(names.isEmpty() ? "" : " ").put('t').put(i);
            }
        }
        return names.isEmpty() ? alias() : names.toString();
    }

    private String generateReadModeHint() {
        final String[] modes = {"mmap", "io", "direct_io"};
        return switch (rnd.nextInt(6)) {
            case 0 -> "read_mode(" + modes[rnd.nextInt(3)] + ") ";
            case 1 -> "read_mode(" + modes[rnd.nextInt(3)] + " " + alias() + ") ";
            case 2 ->
                    "read_mode((" + modes[rnd.nextInt(3)] + " " + alias() + ") (" + modes[rnd.nextInt(3)] + " " + alias() + ")) ";
            case 3 -> "read_mode((" + modes[rnd.nextInt(3)] + ") (" + modes[rnd.nextInt(3)] + " " + alias() + ")) ";
            default -> "";
        };
    }

    private String generateRuntimeFilterHint() {
        return switch (rnd.nextInt(5)) {
            case 0 -> "runtime_filter ";
            case 1 -> "runtime_filter(" + generateNames() + ") ";
            case 2 -> "runtime_filter((" + alias() + " " + alias() + ")) ";
            default -> "";
        };
    }

    /**
     * The select list, the joined tables, the conditions and the grouping.
     */
    private String generateSelect() {
        final StringSink sql = new StringSink();
        if (rnd.nextInt(4) == 0) {
            for (int i = 0; i < inputCount; i++) {
                sql.put(i > 0 ? ", t" : "t").put(i).put(".id a").put(i).put(", t").put(i).put(".v b").put(i);
            }
            sql.put(hasGroupings ? ", q.m m0, q.n n0, p.m m1, p.n n1" : "");
            return sql.put(" FROM ").put(from).put(where).toString();
        }
        final ObjList<String> keys = new ObjList<>();
        for (int i = rnd.nextInt(3); i > 0; i--) {
            keys.add(alias() + "." + new String[]{"k", "j", "y", "s", "id"}[rnd.nextInt(5)] + " c" + i);
        }
        for (int i = 0, n = keys.size(); i < n; i++) {
            sql.put(keys.getQuick(i)).put(", ");
        }
        for (int i = 0, n = 1 + rnd.nextInt(4); i < n; i++) {
            sql.put(i > 0 ? ", " : "").put(AGGREGATES[rnd.nextInt(AGGREGATES.length)].replace("%s", alias())).put(" r").put(i);
        }
        sql.put(hasGroupings ? ", max(q.m) m0, min(q.n) n0, min(p.m) m1, max(p.n) n1" : "").put(" FROM ").put(from).put(where);
        for (int i = 0, n = keys.size(); i < n; i++) {
            sql.put(i > 0 ? ", " : " GROUP BY ").put(keys.getQuick(i).split(" ")[1]);
        }
        return sql.toString();
    }

    /**
     * Some of the tables in any order, with any parentheses.
     */
    private String generateShape() {
        final ObjList<String> names = new ObjList<>();
        for (int i = 0; i < inputCount; i++) {
            names.insert(rnd.nextInt(names.size() + 1), 1, "t" + i);
        }
        if (rnd.nextInt(4) == 0) {
            names.setPos(1 + rnd.nextInt(inputCount));
        }
        while (names.size() > 1 && rnd.nextInt(3) > 0) {
            final int left = rnd.nextInt(names.size() - 1);
            names.setQuick(left, "(" + names.getQuick(left) + " " + names.getQuick(left + 1) + ")");
            names.remove(left + 1);
        }
        final StringSink shape = new StringSink();
        for (int i = 0, n = names.size(); i < n; i++) {
            shape.put(i > 0 ? " " : "").put(names.getQuick(i));
        }
        return shape.toString();
    }

    /**
     * A condition that a grouping by the column k has the same answer to for all rows of a group.
     */
    private String groupCondition() {
        return switch (rnd.nextInt(4)) {
            case 0 -> "now() < '1980-01-01'";
            case 1 -> "now() > '1980-01-01'";
            default -> "k < " + (1 + rnd.nextInt(5));
        };
    }

    private String quoted(int count) {
        return rnd.nextInt(6) == 0 ? "NULL" : "'x" + rnd.nextInt(count) + "'";
    }

    private String sourceOf(String alias) {
        return sources.getQuick(Integer.parseInt(alias.substring(1)));
    }

    /**
     * The rows of the query, null when the engine fails it.
     */
    private String sortedRows(QueryEngine engine, String sql) {
        try {
            return sorted(rows(engine, sql));
        } catch (SqlException e) {
            LOG.info().$("failed [engine=").$(engine.name()).$(", sql=").$(sql).$(", error=").$(e.getFlyweightMessage()).I$();
            return null;
        } catch (AssertionError | CairoException e) {
            throw new AssertionError(sql + "\n" + e.getMessage(), e);
        }
    }

    private String value(int count) {
        return rnd.nextInt(6) == 0 ? "NULL" : String.valueOf(rnd.nextInt(count));
    }

    private String windowAggregate() {
        return WINDOW_AGGREGATES[rnd.nextInt(WINDOW_AGGREGATES.length)];
    }
}
