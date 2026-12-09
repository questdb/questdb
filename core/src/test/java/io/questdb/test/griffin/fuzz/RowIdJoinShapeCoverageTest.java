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

import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.model.ExecutionModel;
import io.questdb.griffin.model.IQueryModel;
import io.questdb.std.Chars;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Pins the join side {@link QueryGenerator} has to keep producing for SPLICE JOIN and HORIZON JOIN: a WINDOW JOIN
 * sub-query ordered by its master's designated timestamp (see {@link FuzzSource#rowIdJoinSide}). Its rows arrive in
 * timestamp order without random access, and those two joins read their sides by row id, so ORDER BY keeps its sort
 * for them. QueryFuzzTest skips a query that fails to compile on both storages, so it stays green if that sort goes
 * missing; {@link #testWindowJoinSideKeepsRandomAccess} compiles the WINDOW JOIN sides of the corpus to catch that.
 * The same joins read a covering-index scan with a residual that is unstable within an execution, which runs as a
 * serial filter, so the filter copies the rows it passes for them; {@link #testUnstableResidualSideKeepsRandomAccess}
 * compiles those sides of the corpus.
 * The generator is random, so each assertion runs over a corpus drawn from a fixed seed.
 */
public class RowIdJoinShapeCoverageTest extends AbstractCairoTest {
    private static final int CORPUS_SIZE = 20_000;
    // The seed of a fuzz run whose tables all index sym with a posting index that has INCLUDE columns, which the
    // covering-index sides need; the run of the default seed has no such table.
    private static final long COVERING_CORPUS_SEED = 90;
    // The unstable residual on the covering-index scan, next to a stable predicate on a covered column.
    private static final Pattern COVERING_RESIDUAL_SIDE = Pattern.compile(
            "\\(SELECT [^()]+ FROM fuzz_t\\d+ WHERE sym = '[^']*' AND [^()]+ AND rnd_double\\(\\) < 2\\.0\\)"
    );
    // The unstable residual above a runtime-constant WHERE over the covering-index scan; group 1 is the table.
    private static final Pattern COVERING_STACKED_SIDE = Pattern.compile(
            "\\(SELECT \\* FROM \\(SELECT \\* FROM \\(SELECT [^()]+ FROM (fuzz_t\\d+) WHERE sym = '[^']*'\\) "
                    + "WHERE now\\(\\) > '1970-01-01'\\) WHERE rnd_double\\(\\) < 2\\.0\\)"
    );
    // Each side of a SPLICE JOIN and the left-hand side of a HORIZON JOIN read the WINDOW JOIN sub-query one time in
    // five, so the 20_000-query corpus holds over a hundred SPLICE JOINs and HORIZON JOINs over it. The floor leaves
    // a wide margin below that.
    private static final int MIN_QUERIES_PER_SHAPE = 40;
    private static final Pattern WINDOW_JOIN_SIDE = Pattern.compile("\\(SELECT t\\.\\*, count\\(\\) AS wc, sum\\(p\\.k\\) AS ws FROM fuzz_t\\d+ t WINDOW JOIN ");

    @Test
    public void testCorpusCoversWindowJoinSides() throws Exception {
        assertMemoryLeak(() -> {
            final ObjList<String> corpus = generateCorpus();
            assertCorpusCount(corpus, " SPLICE JOIN ", WINDOW_JOIN_SIDE);
            assertCorpusCount(corpus, " HORIZON JOIN ", WINDOW_JOIN_SIDE);
        });
    }

    @Test
    public void testCorpusCoversUnstableResidualSides() throws Exception {
        assertMemoryLeak(() -> {
            final ObjList<String> corpus = generateCorpus(new Rnd(COVERING_CORPUS_SEED, 0x7041));
            for (Pattern side : new Pattern[]{COVERING_RESIDUAL_SIDE, COVERING_STACKED_SIDE}) {
                assertCorpusCount(corpus, " SPLICE JOIN ", side);
                assertCorpusCount(corpus, " HORIZON JOIN ", side);
            }
        });
    }

    @Test
    public void testUnstableResidualSideKeepsRandomAccess() throws Exception {
        // A covering-index scan offers page frames but no random access, and its unstable residual runs as a serial
        // filter, which offers neither, so the filter copies the rows it passes for SPLICE JOIN and the single-threaded
        // HORIZON JOIN. No such join may fail for the lack of random access where its twin compiles: the same query with
        // the residual left stable, which runs as a parallel filter, or with the bare table in place of the side. A twin
        // that fails, for example over a WINDOW JOIN on the other side that lost its ORDER BY, skips the query. The
        // check counts the queries that read a covering-index scan; a WHERE pushed into the side can fold it to an
        // empty table.
        assertMemoryLeak(() -> {
            final ObjList<String> corpus = generateCorpus(new Rnd(COVERING_CORPUS_SEED, 0x7041));
            int residualCompiled = 0;
            int stackedCompiled = 0;
            for (int i = 0, n = corpus.size(); i < n; i++) {
                final String sql = corpus.getQuick(i);
                final boolean hasResidualSide = COVERING_RESIDUAL_SIDE.matcher(sql).find();
                final boolean hasStackedSide = COVERING_STACKED_SIDE.matcher(sql).find();
                if (!hasResidualSide && !hasStackedSide) {
                    continue;
                }
                String twin = sql;
                if (hasResidualSide) {
                    final Matcher matcher = COVERING_RESIDUAL_SIDE.matcher(twin);
                    final StringBuilder stable = new StringBuilder();
                    while (matcher.find()) {
                        matcher.appendReplacement(stable, Matcher.quoteReplacement(matcher.group().replace(" AND rnd_double() < 2.0)", ")")));
                    }
                    twin = matcher.appendTail(stable).toString();
                }
                if (hasStackedSide) {
                    twin = COVERING_STACKED_SIDE.matcher(twin).replaceAll("$1");
                }
                if (!compiles(twin)) {
                    continue;
                }
                final StringSink plan = new StringSink();
                try (RecordCursorFactory ignore = select(sql)) {
                    printSql("EXPLAIN " + sql, plan);
                } catch (SqlException e) {
                    throw new AssertionError(sql + "\n" + e.getFlyweightMessage(), e);
                }
                if (Chars.contains(plan, "CoveringIndex") || Chars.contains(plan, "AdaptiveSymbolPattern")) {
                    residualCompiled += hasResidualSide ? 1 : 0;
                    stackedCompiled += hasStackedSide ? 1 : 0;
                }
            }
            Assert.assertTrue(
                    "only " + residualCompiled + " SPLICE and HORIZON JOINs over an unstable residual on a covering-index scan compiled to read it",
                    residualCompiled >= MIN_QUERIES_PER_SHAPE
            );
            Assert.assertTrue(
                    "only " + stackedCompiled + " SPLICE and HORIZON JOINs over an unstable WHERE above a covering-index scan compiled to read it",
                    stackedCompiled >= MIN_QUERIES_PER_SHAPE
            );
        });
    }

    @Test
    public void testWindowJoinSideKeepsRandomAccess() throws Exception {
        // A WINDOW JOIN offers no page frames, so nothing can read its rows by row id but the sort its ORDER BY keeps.
        // No SPLICE JOIN or HORIZON JOIN over such a side may fail for the lack of random access. SqlOptimiser drops
        // the ORDER BY of a sub-query whose order an outer ORDER BY or aggregation makes irrelevant to it, and then
        // there is no sort to keep, so the check reads the queries whose WINDOW JOIN keeps its ORDER BY.
        assertMemoryLeak(() -> {
            final ObjList<String> corpus = generateCorpus();
            int checked = 0;
            int compiled = 0;
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (int i = 0, n = corpus.size(); i < n; i++) {
                    final String sql = corpus.getQuick(i);
                    if (!WINDOW_JOIN_SIDE.matcher(sql).find() || !isWindowJoinOrderByKept(compiler, sql)) {
                        continue;
                    }
                    checked++;
                    try (RecordCursorFactory ignore = select(sql)) {
                        compiled++;
                    } catch (ImplicitCastException ignore) {
                        // a constant cast the generator draws out of range fails as it folds, as QueryRunner accepts
                    } catch (SqlException e) {
                        final CharSequence message = e.getFlyweightMessage();
                        Assert.assertFalse(sql + "\n" + message, Chars.contains(message, "side of splice join doesn't support random access"));
                        Assert.assertFalse(sql + "\n" + message, Chars.contains(message, "of HORIZON JOIN can only be a table"));
                    }
                }
            }
            Assert.assertTrue(
                    "only " + compiled + " of " + checked + " SPLICE and HORIZON JOINs over a WINDOW JOIN side compiled",
                    compiled >= MIN_QUERIES_PER_SHAPE
            );
        });
    }

    private static void assertCorpusCount(ObjList<String> corpus, String join, Pattern side) {
        int count = 0;
        for (int i = 0, n = corpus.size(); i < n; i++) {
            final String sql = corpus.getQuick(i);
            if (sql.contains(join) && side.matcher(sql).find()) {
                count++;
            }
        }
        Assert.assertTrue(
                "the generator produced " + count + " queries with" + join + "over the side " + side + " in " + CORPUS_SIZE + " queries",
                count >= MIN_QUERIES_PER_SHAPE
        );
    }

    // Whether the query compiles; a constant cast the generator draws out of range fails as it folds, as QueryRunner
    // accepts.
    private static boolean compiles(String sql) {
        try (RecordCursorFactory ignore = select(sql)) {
            return true;
        } catch (SqlException | ImplicitCastException e) {
            return false;
        }
    }

    // Whether a WINDOW JOIN of the optimised query lost its ORDER BY.
    private static boolean hasWindowJoinWithoutOrderBy(IQueryModel model) {
        if (model.getSelectModelType() == IQueryModel.SELECT_MODEL_WINDOW_JOIN && model.getOrderHash().size() == 0) {
            return true;
        }
        final ObjList<IQueryModel> joinModels = model.getJoinModels();
        for (int i = 1, n = joinModels.size(); i < n; i++) {
            if (hasWindowJoinWithoutOrderBy(joinModels.getQuick(i))) {
                return true;
            }
        }
        return (model.getNestedModel() != null && hasWindowJoinWithoutOrderBy(model.getNestedModel()))
                || (model.getUnionModel() != null && hasWindowJoinWithoutOrderBy(model.getUnionModel()));
    }

    // Whether every WINDOW JOIN of the optimised query still carries its ORDER BY. A query the optimiser rejects never
    // reaches the joins.
    private static boolean isWindowJoinOrderByKept(SqlCompiler compiler, String sql) {
        final ExecutionModel executionModel;
        try {
            executionModel = compiler.generateExecutionModel(sql, sqlExecutionContext);
        } catch (SqlException e) {
            return false;
        }
        return executionModel instanceof IQueryModel model && !hasWindowJoinWithoutOrderBy(model);
    }

    // The corpus over the tables of a fixed-seed fuzz run.
    private ObjList<String> generateCorpus() throws SqlException {
        return generateCorpus(new Rnd(0x5eed, 0x7041));
    }

    // The corpus over the tables of the fuzz run the generator draws.
    private ObjList<String> generateCorpus(Rnd rnd) throws SqlException {
        final FuzzConfig config = new FuzzConfig(rnd);
        final FuzzTableFactory factory = new FuzzTableFactory(config);
        final ObjList<FuzzTable> tables = new ObjList<>();
        for (int i = 0; i < config.getNumTables(); i++) {
            tables.add(factory.create(rnd, "fuzz_t" + i, sql -> execute(sql), AbstractCairoTest::drainWalQueue));
        }
        final ObjList<String> corpus = new ObjList<>();
        for (int i = 0; i < CORPUS_SIZE; i++) {
            corpus.add(QueryGenerator.generate(rnd, tables, null, false, true, true, true, true, true, true, config).sql());
        }
        return corpus;
    }
}
