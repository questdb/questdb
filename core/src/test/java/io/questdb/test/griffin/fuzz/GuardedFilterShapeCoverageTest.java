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

package io.questdb.test.griffin.fuzz;

import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.griffin.fuzz.clauses.GuardedFilterClause;
import io.questdb.test.griffin.fuzz.expr.BindContext;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Pins the shapes {@link GuardedFilterClause} has to keep producing. A filter may run a condition
 * that cannot fail ahead of the ones written before it, but never a condition that can fail, and
 * only in a filter over stored values. QueryFuzzTest sees a filter that breaks either rule only on a
 * corpus that guards a condition which fails on the rows the guard rejects, in each context the code
 * generator compiles a filter for, and in a subquery that computes the failing value as a column.
 * The generator is random, so each assertion runs over a corpus drawn from a fixed seed.
 */
public class GuardedFilterShapeCoverageTest extends AbstractCairoTest {
    private static final String[] CONTEXT_NAMES = {
            "WHERE over the table", "WHERE over a CTE", "WHERE over a LIMIT subquery", "LEFT JOIN ON",
            "WHERE after a LEFT JOIN", "computed column"
    };
    private static final int CORPUS_SIZE = 6_000;
    // A condition that cannot fail, over k or sym of the filtered input, as GuardedFilterClause.leaf()
    // writes it.
    private static final Pattern LEAF = Pattern.compile(" AND (?:b\\.)?(?:k > \\d|k IN \\(1, 3, 5\\)|sym = '|sym IN \\('s0', 's2', '5'\\))");
    private static final String[] THROWER_NAMES = {"DECIMAL cast", "INT read"};

    @Test
    public void testBindFormDrawsTheSameRandomSequence() throws Exception {
        // QueryFuzzDriver regenerates a query with a BindContext from the same rnd state and needs the
        // same query back, so the bind form must not draw anything extra.
        final ObjList<FuzzTable> tables = new ObjList<>();
        final FuzzConfig config = createTables(new Rnd(0x5eed, 0x6b01), tables, sql -> {
        }, () -> {
        });
        final Rnd literalRnd = new Rnd(0x5eed, 0x6b02);
        final Rnd bindRnd = new Rnd(0x5eed, 0x6b02);
        int guarded = 0;
        for (int i = 0; i < CORPUS_SIZE; i++) {
            final GeneratedQuery literal = generate(literalRnd, tables, null, config);
            final GeneratedQuery bind = generate(bindRnd, tables, new BindContext(new Rnd(i, i), 50), config);
            Assert.assertEquals("query " + i + ": " + literal.sql(), literalRnd.getSeed0(), bindRnd.getSeed0());
            Assert.assertEquals("query " + i + ": " + literal.sql(), literalRnd.getSeed1(), bindRnd.getSeed1());
            if (literal.shape() == QueryShape.GUARDED_FILTER) {
                Assert.assertEquals(literal.sql(), bind.sql());
                guarded++;
            }
        }
        // The pinned seed draws 233 guarded filters, 4% of the corpus as the band [74, 78) gives, and
        // ten other seeds drew 216 to 263.
        Assert.assertTrue("only " + guarded + " guarded filters in " + CORPUS_SIZE + " queries", guarded >= 150);
    }

    @Test
    public void testCannotFailConditionsAfterDecimalCastPairsAboveFloors() throws Exception {
        // A filter over page frames runs a k or sym condition, which cannot fail, ahead of a pair
        // written before it whose thrower casts to DECIMAL: the cast costs more than the comparison.
        // Each context that takes such conditions has to keep producing that shape.
        final ObjList<FuzzTable> tables = new ObjList<>();
        final Rnd rnd = new Rnd(0x5eed, 0x6b05);
        createTables(rnd, tables, sql -> {
        }, () -> {
        });
        final int[] counts = new int[CONTEXT_NAMES.length];
        for (int i = 0; i < CORPUS_SIZE; i++) {
            final String sql = GuardedFilterClause.generate(rnd, tables.getQuick(0), tables.getQuick(1)).sql();
            final int decimalCastAt = sql.indexOf("::DECIMAL(9, 2)");
            if (decimalCastAt > -1 && lastLeafAt(sql) > decimalCastAt) {
                counts[contextOf(sql)]++;
            }
        }
        // Each of the five contexts that take such conditions draws a sixth of the queries; at least
        // one of their one or two pairs casts to DECIMAL in 5 of 8, and one or two conditions follow
        // the pairs in 2 of 3: about 417 queries per context. The pinned seed gives 395 to 429, and
        // ten other seeds gave 363 to 469.
        for (int context = 0; context < 5; context++) {
            Assert.assertTrue(
                    "the generator produced " + counts[context] + " " + CONTEXT_NAMES[context]
                            + " queries with a k or sym condition after a DECIMAL cast pair in " + CORPUS_SIZE + " queries",
                    counts[context] >= 300
            );
        }
    }

    @Test
    public void testContextsAndThrowersAboveFloors() throws Exception {
        final ObjList<FuzzTable> tables = new ObjList<>();
        final Rnd rnd = new Rnd(0x5eed, 0x6b03);
        createTables(rnd, tables, sql -> {
        }, () -> {
        });
        final int[][] counts = new int[CONTEXT_NAMES.length][THROWER_NAMES.length];
        final int[] orForms = new int[CONTEXT_NAMES.length];
        for (int i = 0; i < CORPUS_SIZE; i++) {
            final GeneratedQuery query = GuardedFilterClause.generate(rnd, tables.getQuick(0), tables.getQuick(1));
            final String sql = query.sql();
            Assert.assertNotNull(sql, query.referenceSql());
            Assert.assertTrue(sql, query.deterministic());
            final int context = contextOf(sql);
            if (sql.contains("::DECIMAL(9, 2)")) {
                counts[context][0]++;
            }
            if (hasIntRead(sql)) {
                counts[context][1]++;
            }
            if (sql.contains(" !~ ") || sql.contains(" NOT IN ") || sql.contains(" <> '5'")) {
                orForms[context]++;
            }
        }
        // The pinned seed gives 484 to 655 queries per context and thrower kind and 485 to 669 OR
        // forms per context; ten other seeds gave at least 440 and 470.
        for (int context = 0; context < CONTEXT_NAMES.length; context++) {
            for (int thrower = 0; thrower < THROWER_NAMES.length; thrower++) {
                Assert.assertTrue(
                        "the generator produced " + counts[context][thrower] + " " + CONTEXT_NAMES[context] + " queries with a "
                                + THROWER_NAMES[thrower] + " in " + CORPUS_SIZE + " queries",
                        counts[context][thrower] >= 250
                );
            }
            Assert.assertTrue(
                    "the generator produced " + orForms[context] + " " + CONTEXT_NAMES[context] + " queries with an OR form in "
                            + CORPUS_SIZE + " queries",
                    orForms[context] >= 250
            );
        }
    }

    @Test
    public void testGuardedQueriesRunLikeTheirCaseSpelling() throws Exception {
        // Each guarded query runs without an error and returns the rows of its CASE spelling. A
        // filter that ran a guarded condition first, or that moved a comparison over a computed
        // column ahead of its guard, fails on the s0 to s5 texts of vk.
        assertMemoryLeak(() -> {
            final ObjList<FuzzTable> tables = new ObjList<>();
            final Rnd rnd = new Rnd(0x5eed, 0x6b04);
            createTables(rnd, tables, sql -> execute(sql), AbstractCairoTest::drainWalQueue);
            int nonEmpty = 0;
            for (int i = 0; i < 300; i++) {
                final GeneratedQuery query = GuardedFilterClause.generate(rnd, tables.getQuick(0), tables.getQuick(1));
                // A join returns its rows in no fixed order, so the rows compare as sorted lines.
                final String[] rows = sortedLines(query.sql());
                Assert.assertArrayEquals(query.sql(), sortedLines(query.referenceSql()), rows);
                if (rows.length > 1) {
                    nonEmpty++;
                }
            }
            // The pinned seed returns rows for 190 of the 300 queries, and five other seeds for 165 to
            // 192: '5' in vk passes the guards, and the OR forms pass every text the guard rejects.
            Assert.assertTrue("only " + nonEmpty + " of 300 guarded queries returned rows", nonEmpty >= 100);
        });
    }

    // Classifies a query of GuardedFilterClause by the context its filter runs in.
    private static int contextOf(String sql) {
        if (sql.startsWith("WITH q AS ")) {
            return 1;
        }
        if (sql.startsWith("SELECT k, ts FROM (SELECT * FROM ")) {
            return 2;
        }
        if (sql.contains(" LEFT JOIN ")) {
            return sql.contains(" ON a.k = b.k AND ") ? 3 : 4;
        }
        if (sql.startsWith("SELECT k FROM (SELECT k, ")) {
            return 5;
        }
        Assert.assertTrue(sql, sql.startsWith("SELECT k, ts FROM fuzz_t"));
        return 0;
    }

    private static FuzzConfig createTables(Rnd rnd, ObjList<FuzzTable> tables, FuzzTableFactory.SqlExecutor executor, Runnable drainWal) throws Exception {
        final FuzzConfig config = new FuzzConfig(rnd);
        final FuzzTableFactory factory = new FuzzTableFactory(config);
        for (int i = 0; i < config.getNumTables(); i++) {
            tables.add(factory.create(rnd, "fuzz_t" + i, executor, drainWal));
        }
        return config;
    }

    private static GeneratedQuery generate(Rnd rnd, ObjList<FuzzTable> tables, BindContext ctx, FuzzConfig config) {
        return QueryGenerator.generate(rnd, tables, ctx, false, true, true, true, true, true, true, config);
    }

    private static String[] sortedLines(String sql) throws Exception {
        printSql(sql);
        final String[] lines = sink.toString().split("\n");
        Arrays.sort(lines);
        return lines;
    }

    // An implicit INT read of a text: a comparison of a column, or of the computed y, with a number,
    // without a cast.
    private static boolean hasIntRead(String sql) {
        return sql.matches(".*\\b(?:vk|c\\d+) > \\d.*") || sql.contains(" + 1 y ");
    }

    private static int lastLeafAt(String sql) {
        final Matcher matcher = LEAF.matcher(sql);
        int at = -1;
        while (matcher.find()) {
            at = matcher.start();
        }
        return at;
    }
}
