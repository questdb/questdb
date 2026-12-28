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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.TextPlanSink;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.griffin.fuzz.types.ColumnKind;
import io.questdb.test.griffin.fuzz.types.DoubleArrayType;
import org.junit.Assert;
import org.junit.Test;

import java.util.regex.Pattern;

/**
 * Pins the join shapes {@link io.questdb.test.griffin.fuzz.clauses.OuterJoinClause} and
 * {@link io.questdb.test.griffin.fuzz.clauses.TemporalJoinClause} have to keep producing: a LEFT or
 * RIGHT JOIN whose WHERE reduces it to an inner join, with and without a conjunct that compares a
 * text column with a timestamp; a key-less LEFT JOIN after a keyed join, which the planner runs as
 * a memoized nested loop; and a negative LIMIT over an ASOF or LT JOIN that filters both sides.
 * QueryFuzzTest skips a query that fails to compile, so the shapes could stop reaching the plans
 * they aim at and leave the run green; the tests compile the corpus and read the plans. The
 * generator is random, so each assertion runs over a corpus drawn from a fixed seed.
 */
public class OuterJoinShapeCoverageTest extends AbstractCairoTest {
    // a tenth of the default corpus still draws about 50 key-less LEFT JOINs after a keyed join
    private static final int CONCURRENT_CORPUS_SIZE = 2_000;
    private static final int CORPUS_SIZE = 20_000;
    // The outer join band takes 5% of the corpus, about 1_000 queries, half of them per shape, and
    // the negative LIMIT one ASOF or LT JOIN in sixteen; the floors leave a wide margin below that.
    private static final int MIN_COMPILED_NEGATIVE_LIMITS = 10;
    private static final int MIN_QUERIES_PER_SHAPE = 20;
    private static final Pattern NEGATIVE_LIMIT_BOTH_SIDES = Pattern.compile(" (?:ASOF|LT) JOIN .* WHERE .*\\ba\\..* AND .*\\bb\\..* LIMIT -\\d+$");
    private static final Pattern NUMERIC_TEXT_KEY = Pattern.compile(" WHERE (?:a|b)\\.\\S+ NOT LIKE 's%' AND ");
    private static final Pattern TEXT_VS_TIMESTAMP = Pattern.compile("::TIMESTAMP|\\.ts IN \\(|= (?:a|b)\\.(?i:ts)$|\\.(?i:ts) (?:<|<=|>|>=|=|!=) (?:a|b)\\.");

    @Test
    public void testConcurrentCorpusFitsTheJoinBudget() throws Exception {
        // A concurrent run's tables hold up to 1_800 rows, on which a key-less LEFT JOIN after a keyed
        // join would emit millions of rows unless the generator narrows its ON.
        assertMemoryLeak(() -> {
            final Rnd rnd = new Rnd(0x5eed, 0x1a26e);
            final FuzzConfig config = FuzzConfig.forConcurrency(rnd);
            Assert.assertTrue("the tables hold only " + config.getRowsPerTable() + " rows", config.isJoinTooLarge(config.getRowsPerTable() / 16));
            final ObjList<GeneratedQuery> corpus = generateCorpus(rnd, config, CONCURRENT_CORPUS_SIZE);
            int memoized = 0;
            for (int i = 0, n = corpus.size(); i < n; i++) {
                final GeneratedQuery query = corpus.getQuick(i);
                if (query.shape() == QueryShape.OUTER_JOIN && query.sql().contains(" c ON ")) {
                    final long rows = countOf(query.sql());
                    if (rows > -1) {
                        Assert.assertTrue(rows + " rows: " + query.sql(), rows <= FuzzConfig.MAX_JOIN_ROWS);
                        memoized++;
                    }
                }
            }
            assertFloor("key-less LEFT JOINs after a keyed join that compile", memoized);
        });
    }

    @Test
    public void testConcurrentTablesKeepArrayValuesNarrow() throws Exception {
        // The join budget counts rows, so it bounds the time QueryRunner takes to render a result as text only while
        // every cell renders narrow: an array value, of either dimensionality, holds at most 16 elements.
        assertMemoryLeak(() -> {
            final Rnd rnd = new Rnd(0x5eed, 0x1a26e);
            final FuzzTableFactory factory = new FuzzTableFactory(FuzzConfig.forConcurrency(rnd));
            final int[] columnsByDims = new int[3];
            for (int t = 0; t < 8; t++) {
                final FuzzTable table = factory.create(rnd, "fuzz_t" + t, sql -> execute(sql), AbstractCairoTest::drainWalQueue);
                for (int i = 0, n = table.getColumnCount(); i < n; i++) {
                    final FuzzColumn column = table.getColumn(i);
                    if (column.getType().getKind() == ColumnKind.ARRAY) {
                        final String name = column.getName();
                        final int dims = column.getType().getDdl().endsWith("[][]") ? 2 : 1;
                        final String elements = dims == 2 ? "dim_length(" + name + ", 1) * dim_length(" + name + ", 2)" : "dim_length(" + name + ", 1)";
                        assertQuery("SELECT max(" + elements + ") AS elements FROM " + table.getName())
                                .noLeakCheck()
                                .noRandomAccess()
                                .expectSize()
                                .returns("elements\n" + DoubleArrayType.MAX_ELEMENTS + "\n");
                        columnsByDims[dims]++;
                    }
                }
            }
            Assert.assertTrue("one-dimensional array columns", columnsByDims[1] > 0);
            Assert.assertTrue("two-dimensional array columns", columnsByDims[2] > 0);
        });
    }

    @Test
    public void testCorpusCoversOuterJoinShapes() throws Exception {
        assertMemoryLeak(() -> {
            final ObjList<GeneratedQuery> corpus = generateCorpus();
            int left = 0;
            int right = 0;
            int textVsTimestamp = 0;
            int numericTextKey = 0;
            int memoized = 0;
            int negativeLimit = 0;
            for (int i = 0, n = corpus.size(); i < n; i++) {
                final GeneratedQuery query = corpus.getQuick(i);
                final String sql = query.sql();
                if (query.shape() == QueryShape.OUTER_JOIN) {
                    if (sql.contains(" c ON ")) {
                        memoized++;
                        continue;
                    }
                    Assert.assertNotNull(sql, query.fencedSql());
                    Assert.assertTrue(query.fencedSql(), query.fencedSql().contains(" WHERE CASE WHEN ") && query.fencedSql().endsWith(" THEN true ELSE false END"));
                    if (sql.contains(" a LEFT JOIN ")) {
                        left++;
                    } else if (sql.contains(" a RIGHT JOIN ")) {
                        right++;
                    }
                    if (TEXT_VS_TIMESTAMP.matcher(sql).find()) {
                        textVsTimestamp++;
                    }
                    if (NUMERIC_TEXT_KEY.matcher(sql).find()) {
                        numericTextKey++;
                    }
                } else if (query.shape() == QueryShape.TEMPORAL_JOIN && NEGATIVE_LIMIT_BOTH_SIDES.matcher(sql).find()) {
                    negativeLimit++;
                }
            }
            assertFloor("LEFT JOINs reduced by WHERE", left);
            assertFloor("RIGHT JOINs reduced by WHERE", right);
            assertFloor("outer joins comparing a text column with a timestamp", textVsTimestamp);
            assertFloor("outer joins on a numeric text key", numericTextKey);
            assertFloor("key-less LEFT JOINs after a keyed join", memoized);
            assertFloor("negative LIMITs over an ASOF or LT JOIN filtering both sides", negativeLimit);
        });
    }

    @Test
    public void testCorpusReachesTheRewrittenPlans() throws Exception {
        // A WHERE that rejects the NULLs of the NULL-extended side leaves no outer join in the plan,
        // while its fenced form keeps it; a key-less LEFT JOIN after a keyed join memoizes the matches
        // of the keyed join's rows.
        assertMemoryLeak(() -> {
            final ObjList<GeneratedQuery> corpus = generateCorpus();
            int reduced = 0;
            int fencedOuter = 0;
            int memoized = 0;
            int negativeLimit = 0;
            for (int i = 0, n = corpus.size(); i < n; i++) {
                final GeneratedQuery query = corpus.getQuick(i);
                final String sql = query.sql();
                if (query.shape() == QueryShape.OUTER_JOIN) {
                    final String plan = planOf(sql);
                    if (plan == null) {
                        continue;
                    }
                    if (sql.contains(" c ON ")) {
                        // Batch uses Nested Loop Left Join without the legacy memoKeys plan attribute.
                        if (plan.contains("Nested Loop Left Join") && (isBatchEngine() || plan.contains("memoKeys"))) {
                            memoized++;
                        }
                    } else if (!plan.contains("Left") && !plan.contains("Right")) {
                        reduced++;
                        final String fencedPlan = planOf(query.fencedSql());
                        if (fencedPlan != null && (fencedPlan.contains("Left") || fencedPlan.contains("Right"))) {
                            fencedOuter++;
                        }
                    }
                } else if (query.shape() == QueryShape.TEMPORAL_JOIN && NEGATIVE_LIMIT_BOTH_SIDES.matcher(sql).find()) {
                    final String plan = planOf(sql);
                    // Batch formats negative limits as "limit: -N" rather than legacy "Limit value: -N" / " lo: -N".
                    if (plan != null && (isBatchEngine() ? plan.contains("limit: -") : (plan.contains("Limit value: -") || plan.contains(" lo: -")))) {
                        negativeLimit++;
                    }
                }
            }
            assertFloor("outer joins that WHERE reduces to inner joins", reduced);
            assertFloor("fenced forms that keep the outer join", fencedOuter);
            assertFloor("memoized nested loop LEFT JOINs", memoized);
            // about half the random predicates on both sides compile
            Assert.assertTrue("only " + negativeLimit + " negative LIMITs over an ASOF or LT JOIN filtering both sides compiled", negativeLimit >= MIN_COMPILED_NEGATIVE_LIMITS);
        });
    }

    private static void assertFloor(String what, int count) {
        Assert.assertTrue("the generator produced " + count + ' ' + what + " in " + CORPUS_SIZE + " queries", count >= MIN_QUERIES_PER_SHAPE);
    }

    // The row count of the query, or -1 when it does not compile, as QueryFuzzTest accepts.
    private long countOf(String sql) throws SqlException {
        try (RecordCursorFactory factory = select("SELECT count(*) FROM (" + sql + ")")) {
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                Assert.assertTrue(cursor.hasNext());
                return cursor.getRecord().getLong(0);
            }
        } catch (SqlException | CairoException | ImplicitCastException e) {
            return -1;
        }
    }

    // The corpus over the tables of a fixed-seed fuzz run.
    private ObjList<GeneratedQuery> generateCorpus() throws SqlException {
        final Rnd rnd = new Rnd(0x5eed, 0x0e7e);
        return generateCorpus(rnd, new FuzzConfig(rnd), CORPUS_SIZE);
    }

    private ObjList<GeneratedQuery> generateCorpus(Rnd rnd, FuzzConfig config, int size) throws SqlException {
        final FuzzTableFactory factory = new FuzzTableFactory(config);
        final ObjList<FuzzTable> tables = new ObjList<>();
        for (int i = 0, n = Math.max(2, config.getNumTables()); i < n; i++) {
            tables.add(factory.create(rnd, "fuzz_t" + i, sql -> execute(sql), AbstractCairoTest::drainWalQueue));
        }
        final ObjList<GeneratedQuery> corpus = new ObjList<>();
        for (int i = 0; i < size; i++) {
            corpus.add(QueryGenerator.generate(rnd, tables, null, false, true, true, true, true, true, true, true, config));
        }
        return corpus;
    }

    // The plan of the query, or null when it does not compile, as QueryFuzzTest accepts.
    private String planOf(String sql) {
        try (RecordCursorFactory factory = select(sql)) {
            final TextPlanSink planSink = new TextPlanSink();
            planSink.of(factory, sqlExecutionContext);
            return planSink.getSink().toString();
        } catch (SqlException | CairoException | ImplicitCastException e) {
            return null;
        }
    }
}
