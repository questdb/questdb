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

import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlHints;
import io.questdb.griffin.optimiser.RuntimeFilterCatalog;
import io.questdb.griffin.plan.logical.PlanHints;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * Grammar, parsing, scoping, LEGACY guard, ignore reasons, and compiler-pool reuse tests for
 * {@code runtime_filter} plan hints.
 */
public class RuntimeFilterHintTest extends AbstractBatchPlanTest {
    private static final String BASE_JOIN = " f.id, d.name FROM fact f JOIN dim d ON f.k = d.k";
    private static final String FILTERED_JOIN = " f.id, d.name FROM fact f JOIN dim d ON f.k = d.k WHERE f.id > 0";

    @Test
    public void testAllThreeSyntaxFormsAndSpelling() throws Exception {
        assertMemoryLeak(() -> {
            createFactTables();
            final String expectedFilteredJoin = expectedFilteredJoinRows();
            final String expectedStarJoin = expectedStarJoinRows();
            // All valid forms on a 2-way join where d builds SLAVE and probes f (filtered fact disables SMALLER)
            for (String hint : new String[]{
                    "runtime_filter",
                    "RUNTIME_FILTER",
                    "runtime_filter()",
                    "Runtime_Filter ( )",
                    "runtime_filter(f)",
                    "RUNTIME_FILTER(F)",
                    "runtime_filter ( \"f\" )",
                    "runtime_filter((d f))",
                    "RUNTIME_FILTER((D F))",
                    "runtime_filter( ( d /* build */ f -- probe\n ) )",
                    "\n runtime_filter\n(\n(\nd\nf\n)\n)\n",
                    "no_index runtime_filter((d f)) parallel(2)",
                    "leading(f d) runtime_filter(f)",
                    "runtime_filter(f) leading(f d)"
            }) {
                final String sql = "SELECT /*+ " + hint + " */" + FILTERED_JOIN + " ORDER BY f.id, d.name";
                assertNotes(QueryEngine.BATCH, sql);
                assertMatchesUnhinted(sql, expectedFilteredJoin);
                assertCatalogCount(sql, 1);
            }
            // Hint before DISTINCT
            final String distinctSql = "SELECT /*+ runtime_filter((d f)) */ DISTINCT f.k, d.name FROM fact f JOIN dim d ON f.k = d.k WHERE f.id > 0 ORDER BY f.k, d.name";
            assertNotes(QueryEngine.BATCH, distinctSql);
            assertMatchesUnhinted(distinctSql, """
                    k\tname
                    null\tc
                    0\ta
                    1\ta
                    1\tb
                    2\tb
                    3\t
                    """);
            assertCatalogCount(distinctSql, 1);

            // Multi-target list and multi-pair directed forms on a 3-way star join
            final String starBody = " f.id, d.name, t.t FROM fact f JOIN dim d ON f.k = d.k JOIN tag t ON f.g = t.g WHERE f.id > 0 ORDER BY f.id, d.name, t.t";
            for (String hint : new String[]{
                    "leading(f d t) runtime_filter",
                    "leading(f d t) runtime_filter()",
                    "leading(f d t) runtime_filter(f)",
                    "leading(f d t) runtime_filter((d f) (t f))",
                    "leading(f d t) runtime_filter((d f) f)"
            }) {
                final String sql = "SELECT /*+ " + hint + " */" + starBody;
                assertNotes(QueryEngine.BATCH, sql);
                assertMatchesUnhinted(sql, expectedStarJoin);
                assertCatalogCount(sql, 2);
            }

            // Directed pair restricts to only one build input on a 3-way star join
            final String singlePairSql = "SELECT /*+ leading(f d t) runtime_filter((d f)) */" + starBody;
            assertNotes(QueryEngine.BATCH, singlePairSql);
            assertMatchesUnhinted(singlePairSql, expectedStarJoin);
            assertCatalogCount(singlePairSql, 1);

            // Probe target list matching two distinct probe tables on a snowflake join (t -> d and d -> f)
            final String snowflakeBody = " f.id, d.name, t.t FROM fact f JOIN dim d ON f.k = d.k JOIN tag t ON d.w = t.g WHERE f.id > 0 ORDER BY f.id, d.name, t.t";
            final String snowflakeSql = "SELECT /*+ leading(f d t) runtime_filter(f d) */" + snowflakeBody;
            assertNotes(QueryEngine.BATCH, snowflakeSql);
            assertMatchesUnhinted(snowflakeSql, "id\tname\tt\n");
            assertCatalogCount(snowflakeSql, 2);

            // Quoted identifiers with spaces, special chars, Unicode, and doubled quotes
            final String quotedSql = "SELECT /*+ leading(\"f\"\" )\" \"d\"\" a\") runtime_filter((\"d\"\" a\" \"f\"\" )\")) */"
                    + " \"f\"\" )\".id, \"d\"\" a\".name FROM fact \"f\"\" )\" JOIN dim \"d\"\" a\" ON \"f\"\" )\".k = \"d\"\" a\".k"
                    + " WHERE \"f\"\" )\".id > 0 ORDER BY 1, 2";
            assertNotes(QueryEngine.BATCH, quotedSql);
            assertMatchesUnhinted(quotedSql, expectedFilteredJoin);
            assertCatalogCount(quotedSql, 1);

            final String unicodeSql = "SELECT /*+ leading($f größe) runtime_filter((größe $f)) */"
                    + " $f.id, größe.name FROM fact $f JOIN dim größe ON $f.k = größe.k WHERE $f.id > 0 ORDER BY 1, 2";
            assertNotes(QueryEngine.BATCH, unicodeSql);
            assertMatchesUnhinted(unicodeSql, expectedFilteredJoin);
            assertCatalogCount(unicodeSql, 1);

            // Unaliased tables match by table name
            final String unaliasedSql = "SELECT /*+ leading(fact dim) runtime_filter((dim fact)) */ fact.id, dim.name"
                    + " FROM fact JOIN dim ON fact.k = dim.k WHERE fact.id > 0 ORDER BY fact.id, dim.name";
            assertNotes(QueryEngine.BATCH, unaliasedSql);
            assertMatchesUnhinted(unaliasedSql, expectedFilteredJoin);
            assertCatalogCount(unaliasedSql, 1);

            // Duplicate items inside a single runtime_filter(...) deduplicate cleanly with zero notes
            for (String dupItemHint : new String[]{"runtime_filter(f f)", "runtime_filter((d f) (d f))"}) {
                final String dupItemSql = "SELECT /*+ leading(f d) " + dupItemHint + " */" + FILTERED_JOIN + " ORDER BY f.id, d.name";
                assertNotes(QueryEngine.BATCH, dupItemSql);
                assertMatchesUnhinted(dupItemSql, expectedFilteredJoin);
                assertCatalogCount(dupItemSql, 1);
            }

            // Hostile quoted identifiers with doubled quotes and parens never crash on either engine
            for (String hostile : new String[]{
                    "SELECT /*+ runtime_filter(\"a\"\" )\") */ 1",
                    "SELECT /*+ runtime_filter((\"a\"\" )\" \"b\"\" (\")) */ 1",
                    "SELECT /*+ runtime_filter(\"a\"\"\"\"\"@\"b\"\" \") */ 1"
            }) {
                assertRowsOnly(hostile, "1\n1\n");
                TestUtils.assertEquals(hostile, "1\n1\n", rows(QueryEngine.BATCH, hostile));
                Assert.assertTrue(hostile, explain(QueryEngine.BATCH, hostile).contains(" ignored: "));
            }
        });
    }

    @Test
    public void testCompilerPoolReuseZeroStaleState() throws Exception {
        assertMemoryLeak(() -> {
            createFactTables();
            final String hinted1 = "SELECT /*+ leading(f d) runtime_filter((d f)) */" + FILTERED_JOIN;
            final String unhinted = "SELECT" + FILTERED_JOIN;
            final String hinted2 = "SELECT /*+ leading(f d t) runtime_filter((d f) (t f)) */ f.id, d.name, t.t"
                    + " FROM fact f JOIN dim d ON f.k = d.k JOIN tag t ON f.g = t.g WHERE f.id > 0";
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                // 1. Hinted BATCH query populates catalog with rf#1
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory ignored = compiler.compile(hinted1, sqlExecutionContext).getRecordCursorFactory()) {
                    final RuntimeFilterCatalog cat = compiler.getRuntimeFilterCatalogForTesting();
                    Assert.assertEquals(1, cat.getFilterCount());
                    Assert.assertEquals(1, cat.getFilter(0).getId());
                    final ObjList<String> notes = new ObjList<>();
                    compiler.getPlanHintsForTesting().addNotes(notes);
                    Assert.assertEquals(0, notes.size());
                }

                // 2. Unhinted BATCH query leaves catalog completely empty and has no stale hints
                try (RecordCursorFactory ignored = compiler.compile(unhinted, sqlExecutionContext).getRecordCursorFactory()) {
                    Assert.assertTrue(compiler.getRuntimeFilterCatalogForTesting().isEmpty());
                    Assert.assertFalse(compiler.getPlanHintsForTesting().isDeclared(SqlHints.RUNTIME_FILTER_HINT));
                    final ObjList<String> notes = new ObjList<>();
                    compiler.getPlanHintsForTesting().addNotes(notes);
                    Assert.assertEquals(0, notes.size());
                }

                // 3. Hinted LEGACY query leaves catalog empty and records BATCH_ONLY
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                try (RecordCursorFactory ignored = compiler.compile(hinted1, sqlExecutionContext).getRecordCursorFactory()) {
                    Assert.assertTrue(compiler.getRuntimeFilterCatalogForTesting().isEmpty());
                    final ObjList<String> notes = new ObjList<>();
                    compiler.getPlanHintsForTesting().addNotes(notes);
                    Assert.assertEquals(1, notes.size());
                    Assert.assertEquals("runtime_filter((d f)) ignored: " + PlanHints.BATCH_ONLY, notes.getQuick(0));
                }

                // 4. Compilation error does not poison subsequent hinted query
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                Assert.assertThrows(SqlException.class, () -> compiler.compile("SELECT /*+ runtime_filter */ no_such_col FROM fact", sqlExecutionContext));

                // 5. Fresh hinted BATCH query starts clean with filter ids reset to 1 and 2
                try (RecordCursorFactory ignored = compiler.compile(hinted2, sqlExecutionContext).getRecordCursorFactory()) {
                    final RuntimeFilterCatalog cat = compiler.getRuntimeFilterCatalogForTesting();
                    Assert.assertEquals(2, cat.getFilterCount());
                    Assert.assertEquals(1, cat.getFilter(0).getId());
                    Assert.assertEquals(2, cat.getFilter(1).getId());
                    final ObjList<String> notes = new ObjList<>();
                    compiler.getPlanHintsForTesting().addNotes(notes);
                    Assert.assertEquals(0, notes.size());
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testCteAndViewScoping() throws Exception {
        assertMemoryLeak(() -> {
            createFactTables();
            final String expectedFilteredJoin = expectedFilteredJoinRows();
            // Outer runtime_filter does NOT leak across a CTE boundary into the CTE body
            final String outerOverCte = "WITH c AS (SELECT f.id, d.name FROM fact f JOIN dim d ON f.k = d.k WHERE f.id > 0)"
                    + " SELECT /*+ runtime_filter */ * FROM c ORDER BY id, name";
            assertNotes(QueryEngine.BATCH, outerOverCte, "runtime_filter() ignored: " + PlanHints.RF_NO_ELIGIBLE_JOIN);
            assertCatalogCount(outerOverCte, 0);
            assertMatchesUnhinted(outerOverCte, expectedFilteredJoin);

            // Hint inside the CTE body applies to the CTE's join
            final String insideCte = "WITH c AS (SELECT /*+ runtime_filter(f) */ f.id, d.name FROM fact f JOIN dim d ON f.k = d.k WHERE f.id > 0)"
                    + " SELECT * FROM c ORDER BY id, name";
            assertNotes(QueryEngine.BATCH, insideCte);
            assertCatalogCount(insideCte, 1);
            assertMatchesUnhinted(insideCte, expectedFilteredJoin);

            // Hint inside a view survives view expansion and applies cleanly
            execute("CREATE VIEW v_rf AS (SELECT /*+ leading(f d) runtime_filter((d f)) */ f.id, d.name FROM fact f JOIN dim d ON f.k = d.k WHERE f.id > 0)");
            drainWalAndViewQueues();
            final String fromView = "SELECT * FROM v_rf ORDER BY id, name";
            assertNotes(QueryEngine.BATCH, fromView);
            assertCatalogCount(fromView, 1);
            assertMatchesUnhinted(fromView, expectedFilteredJoin);
        });
    }

    @Test
    public void testDefaultOffZeroWork() throws Exception {
        assertMemoryLeak(() -> {
            createFactTables();
            for (String sql : new String[]{
                    "SELECT" + BASE_JOIN + " ORDER BY f.id, d.name",
                    "SELECT" + FILTERED_JOIN + " ORDER BY f.id, d.name",
                    "SELECT f.id, d.name, t.t FROM fact f JOIN dim d ON f.k = d.k JOIN tag t ON f.g = t.g ORDER BY 1, 2, 3",
                    "SELECT f.id FROM fact f WHERE f.k IN (SELECT k FROM dim) ORDER BY f.id"
            }) {
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (
                        SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                        RecordCursorFactory ignored = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()
                ) {
                    Assert.assertFalse(sql, compiler.getPlanHintsForTesting().isDeclared(SqlHints.RUNTIME_FILTER_HINT));
                    Assert.assertTrue(sql, compiler.getRuntimeFilterCatalogForTesting().isEmpty());
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
                assertNotes(QueryEngine.BATCH, sql);
            }
        });
    }

    @Test
    public void testDuplicateAndOverrideNotes() throws Exception {
        assertMemoryLeak(() -> {
            createFactTables();
            // Duplicate in same SELECT: earlier one is ignored with standard note, later one wins
            final String dup1 = "SELECT /*+ runtime_filter runtime_filter(f) */" + FILTERED_JOIN + " ORDER BY f.id, d.name";
            assertNotes(QueryEngine.BATCH, dup1, "runtime_filter() ignored: the SELECT has another one after it");
            assertCatalogCount(dup1, 1);
            assertMatchesUnhinted(dup1);

            final String dup2 = "SELECT /*+ runtime_filter(f) runtime_filter((d f)) */" + FILTERED_JOIN + " ORDER BY f.id, d.name";
            assertNotes(QueryEngine.BATCH, dup2, "runtime_filter(f) ignored: the SELECT has another one after it");
            assertCatalogCount(dup2, 1);
            assertMatchesUnhinted(dup2);

            final String dup3 = "SELECT /*+ runtime_filter((d f)) RUNTIME_FILTER() */" + FILTERED_JOIN + " ORDER BY f.id, d.name";
            assertNotes(QueryEngine.BATCH, dup3, "RUNTIME_FILTER((d f)) ignored: the SELECT has another one after it");
            assertCatalogCount(dup3, 1);
            assertMatchesUnhinted(dup3);

            // Outer SELECT overrides inner SELECT's runtime_filter
            final String outerOverridesInner = "SELECT /*+ runtime_filter(f) */ * FROM ("
                    + "SELECT /*+ runtime_filter(d) */" + FILTERED_JOIN + ") ORDER BY id, name";
            assertNotes(QueryEngine.BATCH, outerOverridesInner,
                    "runtime_filter(d) ignored: " + PlanHints.OVERRIDDEN);
            assertCatalogCount(outerOverridesInner, 1);
            assertMatchesUnhinted(outerOverridesInner);

            // Outer empty runtime_filter() / bare runtime_filter overrides inner runtime_filter(f)
            for (String outer : new String[]{"runtime_filter", "runtime_filter()"}) {
                final String sql = "SELECT /*+ " + outer + " */ * FROM (SELECT /*+ runtime_filter(f) */" + FILTERED_JOIN + ") ORDER BY id, name";
                assertNotes(QueryEngine.BATCH, sql, "runtime_filter(f) ignored: " + PlanHints.OVERRIDDEN);
                assertCatalogCount(sql, 1);
                assertMatchesUnhinted(sql);
            }
        });
    }

    @Test
    public void testLegacyEngineRecordsBatchOnly() throws Exception {
        assertMemoryLeak(() -> {
            createFactTables();
            final String[][] cases = {
                    {"SELECT /*+ runtime_filter */" + FILTERED_JOIN + " ORDER BY f.id, d.name",
                            "runtime_filter() ignored: " + PlanHints.BATCH_ONLY},
                    {"SELECT /*+ runtime_filter() */" + FILTERED_JOIN + " ORDER BY f.id, d.name",
                            "runtime_filter() ignored: " + PlanHints.BATCH_ONLY},
                    {"SELECT /*+ runtime_filter(f) */" + FILTERED_JOIN + " ORDER BY f.id, d.name",
                            "runtime_filter(f) ignored: " + PlanHints.BATCH_ONLY},
                    {"SELECT /*+ runtime_filter((d f)) */" + FILTERED_JOIN + " ORDER BY f.id, d.name",
                            "runtime_filter((d f)) ignored: " + PlanHints.BATCH_ONLY},
                    {"SELECT /*+ runtime_filter */ 1",
                            "runtime_filter() ignored: " + PlanHints.BATCH_ONLY}
            };
            for (String[] tc : cases) {
                assertLegacyPlanHints(tc[0], tc[1]);
            }

            // Multiple items each get BATCH_ONLY on LEGACY
            final String multiSql = "SELECT /*+ runtime_filter((d f) (t f)) */ f.id, d.name, t.t"
                    + " FROM fact f JOIN dim d ON f.k = d.k JOIN tag t ON f.g = t.g ORDER BY 1, 2, 3";
            assertLegacyPlanHints(multiSql,
                    "runtime_filter((d f)) ignored: " + PlanHints.BATCH_ONLY,
                    "runtime_filter((t f)) ignored: " + PlanHints.BATCH_ONLY);

            // Outer overriding inner on LEGACY: outer gets BATCH_ONLY while inner preserves OVERRIDDEN
            final String nestedLegacy = "SELECT /*+ runtime_filter(f) */ * FROM ("
                    + "SELECT /*+ runtime_filter(d) */" + FILTERED_JOIN + ") ORDER BY id, name";
            assertLegacyPlanHints(nestedLegacy,
                    "runtime_filter(f) ignored: " + PlanHints.BATCH_ONLY,
                    "runtime_filter(d) ignored: " + PlanHints.OVERRIDDEN);

            // LEGACY with both leading(f d) and runtime_filter(f): leading stays valid, only runtime_filter gets BATCH_ONLY
            final String leadingAndRfLegacy = "SELECT /*+ leading(f d) runtime_filter(f) */" + FILTERED_JOIN + " ORDER BY f.id, d.name";
            assertLegacyPlanHints(leadingAndRfLegacy,
                    "runtime_filter(f) ignored: " + PlanHints.BATCH_ONLY);
        });
    }

    @Test
    public void testMalformedSyntaxExactPositions() throws Exception {
        assertMemoryLeak(() -> {
            createFactTables();
            // ^ stands directly before the offending character that the note points at
            assertSyntaxError("runtime_filter((d^))", "runtime_filter ignored: two table names expected in '(build probe)'");
            assertSyntaxError("runtime_filter((d f ^x))", "runtime_filter ignored: two table names expected in '(build probe)'");
            assertSyntaxError("runtime_filter((^(d f)))", "runtime_filter ignored: two table names expected in '(build probe)'");
            assertSyntaxError("runtime_filter((d ^(f x)))", "runtime_filter ignored: two table names expected in '(build probe)'");
            assertSyntaxError("runtime_filter((^))", "runtime_filter ignored: table name expected");
            assertSyntaxError("runtime_filter((d f) (^))", "runtime_filter ignored: table name expected");
            assertSyntaxError("runtime_filter(f^, d)", "runtime_filter ignored: unexpected ','");
            assertSyntaxError("runtime_filter((d^, f))", "runtime_filter ignored: unexpected ','");
            assertSyntaxError("runtime_filter(f^.d)", "runtime_filter ignored: unexpected '.'");
            assertSyntaxError("runtime_filter(^'f')", "runtime_filter ignored: unexpected ''f''");
            assertSyntaxError("runtime_filter(f^;)", "runtime_filter ignored: unexpected ';'");
            assertSyntaxError("runtime_filter(^@q)", "runtime_filter ignored: table name expected before '@'");
            assertSyntaxError("runtime_filter((d f)^@q)", "runtime_filter ignored: table name expected before '@'");
            assertSyntaxError("runtime_filter(f@^)", "runtime_filter ignored: sub-query name expected after '@'");
            assertSyntaxError("runtime_filter((d f@^))", "runtime_filter ignored: sub-query name expected after '@'");
            assertSyntaxError("runtime_filter((d f ^", "runtime_filter ignored: ')' expected");
            assertSyntaxError("runtime_filter(f ^", "runtime_filter ignored: ')' expected");

            // Hints before an error survive; hints after an error are dropped with "syntax error in the hints before it"
            assertSyntaxError("leading(f d) runtime_filter((d^)) parallel(2)",
                    "runtime_filter ignored: two table names expected in '(build probe)'",
                    "parallel ignored: syntax error in the hints before it");

            // Valid runtime_filter before an unrelated hint error still plans its runtime filter
            final String validBeforeErr = "SELECT /*+ runtime_filter(f) place_group_by(f, d) */" + FILTERED_JOIN + " ORDER BY f.id, d.name";
            assertSyntaxError("runtime_filter(f) place_group_by(f^, d)", "place_group_by ignored: unexpected ','");
            assertCatalogCount(validBeforeErr, 1);
            assertMatchesUnhinted(validBeforeErr);
        });
    }

    @Test
    public void testQbNameScoping() throws Exception {
        assertMemoryLeak(() -> {
            createFactTables();
            // Probe target inside a named subquery matches f@sub and rejects f@other
            final String subQuery = "SELECT /*+ leading(g d) runtime_filter(%s) */ g.id, d.name"
                    + " FROM (SELECT /*+ qb_name(sub) */ f.id, f.k FROM fact f WHERE f.id > 0) g"
                    + " JOIN dim d ON g.k = d.k ORDER BY g.id, d.name";
            assertNotes(QueryEngine.BATCH, String.format(subQuery, "f@sub"));
            assertCatalogCount(String.format(subQuery, "f@sub"), 1);
            assertMatchesUnhinted(String.format(subQuery, "f@sub"));

            // Case-insensitive and quoted @qb_name
            assertNotes(QueryEngine.BATCH, String.format(subQuery, "F@SUB"));
            assertCatalogCount(String.format(subQuery, "F@SUB"), 1);
            assertNotes(QueryEngine.BATCH, String.format(subQuery, "\"f\"@\"sub\""));
            assertCatalogCount(String.format(subQuery, "\"f\"@\"sub\""), 1);

            // Directed (build probe) with @qb_name on both build and probe subqueries
            final String bothNamed = "SELECT /*+ leading(g h) runtime_filter((d@rhs f@lhs)) */ g.id, h.name"
                    + " FROM (SELECT /*+ qb_name(lhs) */ f.id, f.k FROM fact f WHERE f.id > 0) g"
                    + " JOIN (SELECT /*+ qb_name(rhs) */ d.k, d.name FROM dim d WHERE d.w IS NOT NULL) h"
                    + " ON g.k = h.k ORDER BY g.id, h.name";
            assertNotes(QueryEngine.BATCH, bothNamed);
            assertCatalogCount(bothNamed, 1);
            assertMatchesUnhinted(bothNamed);

            // Wrong @qb_name reports RF_UNMATCHED_TARGET
            assertNotes(QueryEngine.BATCH, String.format(subQuery, "f@other"),
                    "runtime_filter(f@other) ignored: " + PlanHints.RF_UNMATCHED_TARGET);
            assertCatalogCount(String.format(subQuery, "f@other"), 0);

            // Inner qb_name does NOT inherit outer qb_name
            final String outerNamedOnly = "SELECT /*+ qb_name(outer_blk) leading(g d) runtime_filter(f@outer_blk) */ g.id, d.name"
                    + " FROM (SELECT f.id, f.k FROM fact f WHERE f.id > 0) g"
                    + " JOIN dim d ON g.k = d.k ORDER BY g.id, d.name";
            assertNotes(QueryEngine.BATCH, outerNamedOnly,
                    "runtime_filter(f@outer_blk) ignored: " + PlanHints.RF_UNMATCHED_TARGET);
            assertCatalogCount(outerNamedOnly, 0);
        });
    }

    @Test
    public void testSemanticIgnoreReasons() throws Exception {
        assertMemoryLeak(() -> {
            createFactTables();
            execute("CREATE TABLE quotes (ts TIMESTAMP, p DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO quotes VALUES (0, 1.5), (3_600_000_000, 2.5)");

            // 1. RF_NO_ELIGIBLE_JOIN
            for (String sql : new String[]{
                    "SELECT /*+ runtime_filter */ id FROM fact",
                    "SELECT /*+ runtime_filter */ f.id, d.name FROM fact f CROSS JOIN dim d",
                    "SELECT /*+ runtime_filter */ f.id, d.name FROM fact f FULL JOIN dim d ON f.k = d.k",
                    "SELECT /*+ leading(f d) runtime_filter */ f.id, d.name FROM fact f LEFT JOIN dim d ON f.k = d.k WHERE f.id > 0",
                    "SELECT /*+ runtime_filter */ q1.ts, q2.p FROM quotes q1 ASOF JOIN quotes q2"
            }) {
                assertNotes(QueryEngine.BATCH, sql, "runtime_filter() ignored: " + PlanHints.RF_NO_ELIGIBLE_JOIN);
                assertCatalogCount(sql, 0);
            }

            // 2. RF_UNMATCHED_TARGET (full miss and partial miss)
            final String unmatched = "SELECT /*+ leading(f d) runtime_filter(ghost) */" + FILTERED_JOIN;
            assertNotes(QueryEngine.BATCH, unmatched, "runtime_filter(ghost) ignored: " + PlanHints.RF_UNMATCHED_TARGET);
            assertCatalogCount(unmatched, 0);

            final String partial = "SELECT /*+ leading(f d) runtime_filter(f ghost) */" + FILTERED_JOIN + " ORDER BY f.id, d.name";
            assertNotes(QueryEngine.BATCH, partial, "runtime_filter(ghost) ignored: " + PlanHints.RF_UNMATCHED_TARGET);
            assertCatalogCount(partial, 1);
            assertMatchesUnhinted(partial);

            // 3. RF_WRONG_BUILD_SIDE
            final String reversed = "SELECT /*+ leading(f d) runtime_filter((f d)) */" + FILTERED_JOIN;
            assertNotes(QueryEngine.BATCH, reversed, "runtime_filter((f d)) ignored: " + PlanHints.RF_WRONG_BUILD_SIDE);
            assertCatalogCount(reversed, 0);

            final String leftSlave = "SELECT /*+ leading(f d) runtime_filter((d f)) */ f.id, d.name FROM fact f LEFT JOIN dim d ON f.k = d.k WHERE f.id > 0";
            assertNotes(QueryEngine.BATCH, leftSlave, "runtime_filter((d f)) ignored: " + PlanHints.RF_WRONG_BUILD_SIDE);
            assertCatalogCount(leftSlave, 0);

            // 4. RF_BLOCKED_BY_BARRIER: target behind LIMIT, fallible FilterPlan, SharedReadPlan CTE, and outer-join null-extended side
            final String behindLimit = "SELECT /*+ leading(g d) runtime_filter(f) */ g.id, d.name"
                    + " FROM (SELECT f.id, f.k FROM fact f ORDER BY f.id LIMIT 50) g JOIN dim d ON g.k = d.k";
            assertNotes(QueryEngine.BATCH, behindLimit, "runtime_filter(f) ignored: " + PlanHints.RF_BLOCKED_BY_BARRIER);
            assertCatalogCount(behindLimit, 0);

            // Same query naming subquery alias `g` matches ABOVE_OPERATOR on LimitPlan
            final String aboveLimit = "SELECT /*+ leading(g d) runtime_filter(g) */ g.id, d.name"
                    + " FROM (SELECT f.id, f.k FROM fact f ORDER BY f.id LIMIT 50) g JOIN dim d ON g.k = d.k ORDER BY g.id, d.name";
            assertNotes(QueryEngine.BATCH, aboveLimit);
            assertCatalogCount(aboveLimit, 1);
            assertMatchesUnhinted(aboveLimit);

            final String behindFallible = "SELECT /*+ leading(g d) runtime_filter(f) */ g.k, d.name"
                    + " FROM (SELECT f.k, f.dc FROM fact f WHERE f.dc IS NOT NULL AND 1.0m / (f.dc + 1.0m) > 0) g"
                    + " JOIN dim d ON g.k = d.k";
            assertNotes(QueryEngine.BATCH, behindFallible, "runtime_filter(f) ignored: " + PlanHints.RF_BLOCKED_BY_BARRIER);
            assertCatalogCount(behindFallible, 0);

            final String behindSharedCte = "WITH c AS (SELECT f.k, count(*) n FROM fact f GROUP BY f.k)"
                    + " SELECT /*+ leading(c1 c2) runtime_filter(f) */ c1.k, c1.n, c2.n"
                    + " FROM c c1 JOIN c c2 ON c1.k = c2.k WHERE c1.n > 0";
            assertNotes(QueryEngine.BATCH, behindSharedCte, "runtime_filter(f) ignored: " + PlanHints.RF_BLOCKED_BY_BARRIER);
            assertCatalogCount(behindSharedCte, 0);

            final String behindLeftNullExtended = "SELECT /*+ leading(f d t) runtime_filter(d) */ f.id, d.name, t.t"
                    + " FROM fact f LEFT JOIN dim d ON f.k = d.k JOIN tag t ON f.g = t.g WHERE f.id > 0";
            assertNotes(QueryEngine.BATCH, behindLeftNullExtended, "runtime_filter(d) ignored: " + PlanHints.RF_UNMATCHED_TARGET);
            assertCatalogCount(behindLeftNullExtended, 0);

            // Directed (t f) across a RIGHT JOIN barrier is blocked by canPushJoinFilter
            final String behindRightMasterNull = "SELECT /*+ leading(f d t) runtime_filter((t f)) */ f.id, d.name, t.t"
                    + " FROM fact f RIGHT JOIN dim d ON f.k = d.k JOIN tag t ON d.k = t.g WHERE f.id > 0 OR d.k IS NOT NULL";
            assertNotes(QueryEngine.BATCH, behindRightMasterNull, "runtime_filter((t f)) ignored: " + PlanHints.RF_UNMATCHED_TARGET);
            assertCatalogCount(behindRightMasterNull, 0);

            // Step 2 pushing on f.g across a fallible ON residual on step 1 -> RF_BLOCKED_BY_BARRIER
            final String blockedByFallibleStep = "SELECT /*+ runtime_filter((t f)) */ f.id, d.name, t.t"
                    + " FROM fact f JOIN dim d ON f.k = d.k AND 1.0m / (f.dc + 1.0m) > d.w"
                    + " JOIN tag t ON f.g = t.g WHERE f.id > 0 AND f.dc IS NOT NULL";
            assertNotes(QueryEngine.BATCH, blockedByFallibleStep, "runtime_filter((t f)) ignored: " + PlanHints.RF_BLOCKED_BY_BARRIER);
            assertCatalogCount(blockedByFallibleStep, 0);

            // Outer query sharing one runtime_filter declaration across multiple subqueries:
            // STATUS_MATCHED in one subquery wins over STATUS_BLOCKED_BY_BARRIER / STATUS_WRONG_BUILD_SIDE in another
            final String sharedMatchedAndBlocked = "SELECT /*+ runtime_filter(f) */ a.id, b.id id2"
                    + " FROM (SELECT /*+ leading(f d) */ f.id, d.name FROM fact f JOIN dim d ON f.k = d.k WHERE f.id > 0) a"
                    + " JOIN (SELECT /*+ leading(g d2) */ g.id, d2.name FROM (SELECT f.id, f.k FROM fact f ORDER BY f.id LIMIT 10) g"
                    + " JOIN dim d2 ON g.k = d2.k) b ON a.id = b.id ORDER BY 1, 2";
            assertNotes(QueryEngine.BATCH, sharedMatchedAndBlocked);
            assertCatalogCount(sharedMatchedAndBlocked, 2);
            assertMatchesUnhinted(sharedMatchedAndBlocked);

            final String sharedMatchedAndWrongSide = "SELECT /*+ runtime_filter((d f)) */ u.id, u.name FROM ("
                    + "SELECT /*+ leading(f d) */ f.id, d.name FROM fact f JOIN dim d ON f.k = d.k WHERE f.id > 0"
                    + " UNION ALL "
                    + "SELECT /*+ leading(f d) */ f.id, d.name FROM fact f LEFT JOIN dim d ON f.k = d.k WHERE f.id > 0"
                    + ") u ORDER BY 1, 2";
            assertNotes(QueryEngine.BATCH, sharedMatchedAndWrongSide);
            assertCatalogCount(sharedMatchedAndWrongSide, 1);
            assertMatchesUnhinted(sharedMatchedAndWrongSide);

            // Sibling subqueries with identical hint text: identity-keyed declarations keep their independent statuses
            final String siblingIdenticalText = "SELECT * FROM ("
                    + "SELECT /*+ leading(f d) runtime_filter(f) */ f.id, d.name FROM fact f JOIN dim d ON f.k = d.k WHERE f.id > 0"
                    + ") UNION ALL SELECT * FROM ("
                    + "SELECT /*+ leading(g d) runtime_filter(f) */ g.id, d.name"
                    + " FROM (SELECT f.id, f.k FROM fact f ORDER BY f.id LIMIT 10) g JOIN dim d ON g.k = d.k"
                    + ") ORDER BY 1, 2";
            assertNotes(QueryEngine.BATCH, siblingIdenticalText,
                    "runtime_filter(f) ignored: " + PlanHints.RF_BLOCKED_BY_BARRIER);
            assertCatalogCount(siblingIdenticalText, 1);
            assertMatchesUnhinted(siblingIdenticalText);
        });
    }

    private static String expectedFilteredJoinRows() {
        final StringSink expected = new StringSink();
        expected.put("id\tname\n");
        for (int x = 1; x <= 300; x++) {
            if (x % 11 == 0) {
                expected.put(x).put("\tc\n");
            } else {
                switch (x % 7) {
                    case 0 -> expected.put(x).put("\ta\n");
                    case 1 -> expected.put(x).put("\ta\n").put(x).put("\tb\n").put(x).put("\tb\n");
                    case 2 -> expected.put(x).put("\tb\n");
                    case 3 -> expected.put(x).put("\t\n");
                    default -> {
                    }
                }
            }
        }
        return expected.toString();
    }

    private static String expectedStarJoinRows() {
        final StringSink expected = new StringSink();
        expected.put("id\tname\tt\n");
        for (int x = 1; x <= 300; x++) {
            final int g = x % 3;
            final String[] tags = switch (g) {
                case 0 -> new String[]{"p"};
                case 1 -> new String[]{"", "q", "q"};
                default -> null;
            };
            if (tags == null) {
                continue;
            }
            final String[] names;
            if (x % 11 == 0) {
                names = new String[]{"c"};
            } else {
                names = switch (x % 7) {
                    case 0 -> new String[]{"a"};
                    case 1 -> new String[]{"a", "b", "b"};
                    case 2 -> new String[]{"b"};
                    case 3 -> new String[]{""};
                    default -> null;
                };
            }
            if (names == null) {
                continue;
            }
            final java.util.List<String> pairs = new java.util.ArrayList<>(names.length * tags.length);
            for (String name : names) {
                for (String tag : tags) {
                    pairs.add(name + '\t' + tag);
                }
            }
            pairs.sort(String::compareTo);
            for (String pair : pairs) {
                expected.put(x).put('\t').put(pair).put('\n');
            }
        }
        return expected.toString();
    }

    private void assertCatalogCount(String sql, int expectedFilters) throws Exception {
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
            final CompiledQuery compiled = compiler.compile(sql, sqlExecutionContext);
            try (RecordCursorFactory ignored = compiled.getRecordCursorFactory()) {
                Assert.assertEquals(sql, expectedFilters, compiler.getRuntimeFilterCatalogForTesting().getFilterCount());
            }
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    private void assertLegacyPlanHints(String sql, String... expectedNotes) throws Exception {
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
        try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
            final CompiledQuery compiled = compiler.compile(sql, sqlExecutionContext);
            try (RecordCursorFactory ignored = compiled.getRecordCursorFactory()) {
                Assert.assertTrue(sql, compiler.getRuntimeFilterCatalogForTesting().isEmpty());
                final ObjList<String> actual = new ObjList<>();
                compiler.getPlanHintsForTesting().addNotes(actual);
                Assert.assertEquals(sql + " -> " + actual, expectedNotes.length, actual.size());
                for (int i = 0; i < expectedNotes.length; i++) {
                    Assert.assertEquals(sql, expectedNotes[i], actual.getQuick(i));
                }
            }
            // LEGACY results are identical with or without runtime_filter
            final StringSink unhinted = new StringSink();
            final StringSink hinted = new StringSink();
            TestUtils.printSql(compiler, sqlExecutionContext, withoutHints(sql), unhinted);
            TestUtils.printSql(compiler, sqlExecutionContext, sql, hinted);
            TestUtils.assertEquals(sql, unhinted, hinted);
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    private void assertMatchesUnhinted(String sql) throws Exception {
        final String expected = rows(QueryEngine.BATCH, withoutHints(sql));
        final String actual = rows(QueryEngine.BATCH, sql);
        TestUtils.assertEquals(sql, expected, actual);
        Assert.assertTrue(sql, expected.indexOf('\n') > 0);
    }

    private void assertMatchesUnhinted(String sql, String expected) throws Exception {
        final String unhinted = rows(QueryEngine.BATCH, withoutHints(sql));
        final String actual = rows(QueryEngine.BATCH, sql);
        TestUtils.assertEquals(sql, expected, unhinted);
        TestUtils.assertEquals(sql, expected, actual);
    }

    private void assertNotes(QueryEngine queryEngine, String sql, String... notes) throws Exception {
        final String plan = explain(queryEngine, sql);
        final StringBuilder expected = new StringBuilder();
        for (String note : notes) {
            if (!note.isEmpty()) {
                expected.append("  - ").append(note).append('\n');
            }
        }
        final StringBuilder actual = new StringBuilder();
        plan.lines().filter(line -> line.contains(" ignored: ")).forEach(line -> actual.append(line).append('\n'));
        Assert.assertEquals(sql + '\n' + plan, expected.toString(), actual.toString());
    }

    private void assertSyntaxError(String hints, String... notes) throws Exception {
        final int position = "EXPLAIN SELECT /*+ ".length() + hints.indexOf('^');
        for (int i = 0; i < notes.length; i++) {
            notes[i] += " [position=" + position + ']';
        }
        final String sql = "SELECT /*+ " + hints.replace("^", "") + "*/" + FILTERED_JOIN + " ORDER BY f.id, d.name";
        assertNotes(QueryEngine.BATCH, sql, notes);
        assertMatchesUnhinted(sql);
    }
}
