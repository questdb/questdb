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
 * The same joins read a covering-index scan under filters (see {@link FuzzSource#rowIdJoinSide}): a residual that is
 * unstable within a cursor, which runs as a serial filter, so the filter copies the rows it passes for them, directly
 * over the scan or over an ORDER BY that skips its sort for it, and chains of runtime-constant and constant-true WHEREs
 * or a stable WHERE above that ORDER BY; {@link #testUnstableResidualSideKeepsRandomAccess} compiles those sides of
 * the corpus. SPLICE JOIN, but not HORIZON JOIN, also reads a stream GROUP BY ordered by its designated timestamp under
 * chains of unstable, runtime-constant and stable WHEREs (see {@link FuzzSource#rowIdJoinSide}), whose rows reach those
 * WHEREs without page frames or random access, so the join copies them above every WHERE;
 * {@link #testFilteredStreamSideCopiedAboveWhereClauses} compiles those sides of the corpus.
 * The generator is random, so each assertion runs over a corpus drawn from a fixed seed.
 */
public class RowIdJoinShapeCoverageTest extends AbstractCairoTest {
    private static final int CORPUS_SIZE = 20_000;
    // The seed of a fuzz run whose tables all index sym with a posting index that has INCLUDE columns, which the
    // covering-index sides need; the run of the default seed has no such table.
    private static final long COVERING_CORPUS_SEED = 90;
    // A covering-index side takes one of six forms, so their corpus is larger than the WINDOW JOIN one: each form is a
    // side of over a hundred SPLICE JOINs and HORIZON JOINs in it, which leaves a wide margin above the floor. The
    // five forms of a filtered stream GROUP BY side, which only SPLICE JOIN reads, share that corpus for the same
    // reason.
    private static final int COVERING_CORPUS_SIZE = 100_000;
    // A constant-true WHERE above a runtime-constant one over an ORDER BY over the covering-index scan; group 1 is the
    // table.
    private static final Pattern COVERING_ORDERED_CONSTANT_SIDE = Pattern.compile(
            "\\(SELECT \\* FROM \\(SELECT \\* FROM \\(SELECT [^()]+ FROM (fuzz_t\\d+) WHERE sym = '[^']*' ORDER BY \\w+\\) "
                    + "WHERE now\\(\\) > '1970-01-01'\\) WHERE 1 = 1\\)"
    );
    // The unstable WHERE above an ORDER BY over the covering-index scan; group 1 is the table.
    private static final Pattern COVERING_ORDERED_SIDE = Pattern.compile(
            "\\(SELECT \\* FROM \\(SELECT [^()]+ FROM (fuzz_t\\d+) WHERE sym = '[^']*' ORDER BY \\w+\\) WHERE rnd_double\\(\\) < 2\\.0\\)"
    );
    // A sub-query filter, which is stable within a cursor, above a runtime-constant WHERE over an ORDER BY over the
    // covering-index scan; group 1 is the table.
    private static final Pattern COVERING_ORDERED_STABLE_SIDE = Pattern.compile(
            "\\(SELECT \\* FROM \\(SELECT \\* FROM \\(SELECT [^()]+ FROM (fuzz_t\\d+) WHERE sym = '[^']*' ORDER BY \\w+\\) "
                    + "WHERE now\\(\\) > '1970-01-01'\\) WHERE \\(SELECT count\\(\\) FROM fuzz_t\\d+\\) >= 0\\)"
    );
    // The unstable WHERE above a runtime-constant one over an ORDER BY over the covering-index scan; group 1 is the
    // table.
    private static final Pattern COVERING_ORDERED_STACKED_SIDE = Pattern.compile(
            "\\(SELECT \\* FROM \\(SELECT \\* FROM \\(SELECT [^()]+ FROM (fuzz_t\\d+) WHERE sym = '[^']*' ORDER BY \\w+\\) "
                    + "WHERE now\\(\\) > '1970-01-01'\\) WHERE rnd_double\\(\\) < 2\\.0\\)"
    );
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
    // The stream GROUP BY under an ORDER BY on its designated timestamp; group 1 is the bare stream GROUP BY.
    private static final String ORDERED_STREAM = "\\(SELECT \\* FROM (\\(SELECT ts AS ts, count\\(\\) AS cnt FROM fuzz_t\\d+ SAMPLE BY \\w+\\)) ORDER BY ts\\)";
    // The ordered stream GROUP BY under a runtime-constant WHERE; group 1 is the bare stream GROUP BY.
    private static final String ORDERED_STREAM_UNDER_NOW = "\\(SELECT \\* FROM " + ORDERED_STREAM + " WHERE now\\(\\) > '1970-01-01'\\)";
    // The unstable WHERE above another one over the ordered stream GROUP BY; group 1 is the bare stream GROUP BY.
    private static final Pattern STREAM_ORDERED_PAIR_SIDE = Pattern.compile(
            "\\(SELECT \\* FROM \\(SELECT \\* FROM " + ORDERED_STREAM + " WHERE rnd_double\\(\\) < 3\\.0\\) WHERE rnd_double\\(\\) < 2\\.0\\)"
    );
    // The unstable WHERE above a projection of a runtime-constant WHERE over the ordered stream GROUP BY; group 1 is the
    // bare stream GROUP BY.
    private static final Pattern STREAM_ORDERED_PROJECTED_SIDE = Pattern.compile(
            "\\(SELECT \\* FROM \\(SELECT ts, cnt \\* 2 AS cnt FROM " + ORDERED_STREAM_UNDER_NOW + "\\) WHERE rnd_double\\(\\) < 2\\.0\\)"
    );
    // The unstable WHERE over the ordered stream GROUP BY; group 1 is the bare stream GROUP BY.
    private static final Pattern STREAM_ORDERED_SIDE = Pattern.compile("\\(SELECT \\* FROM " + ORDERED_STREAM + " WHERE rnd_double\\(\\) < 2\\.0\\)");
    // A sub-query filter, which is stable within a cursor, above a runtime-constant WHERE over the ordered stream GROUP
    // BY; group 1 is the bare stream GROUP BY.
    private static final Pattern STREAM_ORDERED_STABLE_SIDE = Pattern.compile(
            "\\(SELECT \\* FROM " + ORDERED_STREAM_UNDER_NOW + " WHERE \\(SELECT count\\(\\) FROM fuzz_t\\d+\\) >= 0\\)"
    );
    // The unstable WHERE above a runtime-constant one over the ordered stream GROUP BY; group 1 is the bare stream
    // GROUP BY.
    private static final Pattern STREAM_ORDERED_STACKED_SIDE = Pattern.compile(
            "\\(SELECT \\* FROM " + ORDERED_STREAM_UNDER_NOW + " WHERE rnd_double\\(\\) < 2\\.0\\)"
    );
    // Any filtered stream GROUP BY side.
    private static final Pattern STREAM_SIDE = Pattern.compile(ORDERED_STREAM);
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
            final ObjList<String> corpus = generateCorpus(new Rnd(COVERING_CORPUS_SEED, 0x7041), COVERING_CORPUS_SIZE);
            for (Pattern side : new Pattern[]{
                    COVERING_RESIDUAL_SIDE,
                    COVERING_STACKED_SIDE,
                    COVERING_ORDERED_SIDE,
                    COVERING_ORDERED_STACKED_SIDE,
                    COVERING_ORDERED_CONSTANT_SIDE,
                    COVERING_ORDERED_STABLE_SIDE
            }) {
                assertCorpusCount(corpus, " SPLICE JOIN ", side);
                assertCorpusCount(corpus, " HORIZON JOIN ", side);
            }
        });
    }

    @Test
    public void testCorpusCoversFilteredStreamSides() throws Exception {
        assertMemoryLeak(() -> {
            final ObjList<String> corpus = generateCorpus(new Rnd(COVERING_CORPUS_SEED, 0x7041), COVERING_CORPUS_SIZE);
            for (Pattern side : new Pattern[]{
                    STREAM_ORDERED_SIDE,
                    STREAM_ORDERED_STACKED_SIDE,
                    STREAM_ORDERED_PAIR_SIDE,
                    STREAM_ORDERED_STABLE_SIDE,
                    STREAM_ORDERED_PROJECTED_SIDE
            }) {
                assertCorpusCount(corpus, " SPLICE JOIN ", side);
            }
        });
    }

    @Test
    public void testFilteredStreamSideCopiedAboveWhereClauses() throws Exception {
        // A stream GROUP BY offers neither page frames nor random access, so no WHERE above its ORDER BY copies its rows
        // for SPLICE JOIN: the join copies the whole side, directly under it and above every WHERE. So no unstable
        // filter reads a copy, which it would filter again on a rewind, and no copy holds the rows that an unstable
        // WHERE above a projection rejects. No such join may fail for the lack of random access where its twin
        // compiles: the same query with each such side replaced by its stream GROUP BY alone, which the join copies
        // itself. A time-series join that reads no column of a projection over a WHERE but its join keys fails to find
        // the designated timestamp of the projection (a bug), so the twin of the projected side keeps the projection
        // and the WHERE under it. The check counts the queries that read a stream GROUP BY; a WHERE pushed into the
        // side can fold it to an empty table. A covering-index side copies its rows at its WHERE instead, so the check
        // of where each copy sits skips the queries with one.
        assertMemoryLeak(() -> {
            final ObjList<String> corpus = generateCorpus(new Rnd(COVERING_CORPUS_SEED, 0x7041), COVERING_CORPUS_SIZE);
            final Pattern[] streamSides = {
                    STREAM_ORDERED_SIDE,
                    STREAM_ORDERED_STACKED_SIDE,
                    STREAM_ORDERED_PAIR_SIDE,
                    STREAM_ORDERED_STABLE_SIDE,
                    STREAM_ORDERED_PROJECTED_SIDE
            };
            // what the twin reads in place of each side
            final String[] twinSides = {
                    "$1",
                    "$1",
                    "$1",
                    "$1",
                    "(SELECT ts, cnt * 2 AS cnt FROM (SELECT * FROM $1 WHERE now() > '1970-01-01'))"
            };
            final Pattern[] coveringSides = {
                    COVERING_RESIDUAL_SIDE,
                    COVERING_STACKED_SIDE,
                    COVERING_ORDERED_SIDE,
                    COVERING_ORDERED_STACKED_SIDE,
                    COVERING_ORDERED_CONSTANT_SIDE,
                    COVERING_ORDERED_STABLE_SIDE
            };
            final boolean[] hasStreamSide = new boolean[streamSides.length];
            final int[] streamSideCompiled = new int[streamSides.length];
            int copiedByJoin = 0;
            for (int i = 0, n = corpus.size(); i < n; i++) {
                final String sql = corpus.getQuick(i);
                boolean hasSide = false;
                for (int k = 0; k < streamSides.length; k++) {
                    hasStreamSide[k] = streamSides[k].matcher(sql).find();
                    hasSide |= hasStreamSide[k];
                }
                if (!hasSide) {
                    continue;
                }
                String twin = sql;
                for (int k = 0; k < streamSides.length; k++) {
                    if (hasStreamSide[k]) {
                        twin = streamSides[k].matcher(twin).replaceAll(twinSides[k]);
                    }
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
                if (!Chars.contains(plan, "Stream Group By")) {
                    continue;
                }
                for (int k = 0; k < streamSides.length; k++) {
                    streamSideCompiled[k] += hasStreamSide[k] ? 1 : 0;
                }
                // the copy of an unstable filter's input would hold the rows it rejects and filter them again on a rewind
                Assert.assertFalse(sql + "\n" + plan, hasFilterDirectlyAbove(plan, "rnd_double()", "Materialize"));
                boolean hasCoveringSide = false;
                for (Pattern coveringSide : coveringSides) {
                    hasCoveringSide |= coveringSide.matcher(sql).find();
                }
                if (!hasCoveringSide) {
                    Assert.assertTrue(sql + "\n" + plan, isEveryCopyReadBySpliceJoin(plan));
                    copiedByJoin += Chars.contains(plan, "Materialize") ? 1 : 0;
                }
            }
            for (int k = 0; k < streamSides.length; k++) {
                Assert.assertTrue(
                        "only " + streamSideCompiled[k] + " SPLICE JOINs over the side " + streamSides[k] + " compiled to read its stream GROUP BY",
                        streamSideCompiled[k] >= MIN_QUERIES_PER_SHAPE
                );
            }
            Assert.assertTrue(
                    "only " + copiedByJoin + " SPLICE JOINs over a filtered stream side copied it at the join",
                    copiedByJoin >= MIN_QUERIES_PER_SHAPE
            );
        });
    }

    @Test
    public void testUnstableResidualSideKeepsRandomAccess() throws Exception {
        // A covering-index scan offers page frames but no random access, and its unstable residual runs as a serial
        // filter, which offers neither, so the filter copies the rows it passes for SPLICE JOIN and the single-threaded
        // HORIZON JOIN. So does an unstable WHERE above an ORDER BY that skips its sort for it, with the copy directly
        // above its Filter, never below it. A chain of runtime-constant and constant-true WHEREs above that ORDER BY
        // copies the rows at its topmost WHERE, and a stable WHERE above the chain reads the page frames as a parallel
        // filter. No such join may fail for the lack of random access where its twin compiles: the same query with the
        // residual left stable, which runs as a parallel filter, or with the bare table in place of the side. A twin
        // that fails, for example over a WINDOW JOIN on the other side that lost its ORDER BY, skips the query. The
        // check counts the queries that read a covering-index scan; a WHERE pushed into the side can fold it to an
        // empty table.
        assertMemoryLeak(() -> {
            final ObjList<String> corpus = generateCorpus(new Rnd(COVERING_CORPUS_SEED, 0x7041), COVERING_CORPUS_SIZE);
            // the sides whose twin reads the bare table
            final Pattern[] tableSides = {
                    COVERING_STACKED_SIDE,
                    COVERING_ORDERED_SIDE,
                    COVERING_ORDERED_STACKED_SIDE,
                    COVERING_ORDERED_CONSTANT_SIDE,
                    COVERING_ORDERED_STABLE_SIDE
            };
            final boolean[] hasTableSide = new boolean[tableSides.length];
            final int[] tableSideCompiled = new int[tableSides.length];
            int residualCompiled = 0;
            int copiedAboveOrderedFilter = 0;
            for (int i = 0, n = corpus.size(); i < n; i++) {
                final String sql = corpus.getQuick(i);
                final boolean hasResidualSide = COVERING_RESIDUAL_SIDE.matcher(sql).find();
                boolean hasSide = hasResidualSide;
                for (int k = 0; k < tableSides.length; k++) {
                    hasTableSide[k] = tableSides[k].matcher(sql).find();
                    hasSide |= hasTableSide[k];
                }
                if (!hasSide) {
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
                for (int k = 0; k < tableSides.length; k++) {
                    if (hasTableSide[k]) {
                        twin = tableSides[k].matcher(twin).replaceAll("$1");
                    }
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
                    for (int k = 0; k < tableSides.length; k++) {
                        tableSideCompiled[k] += hasTableSide[k] ? 1 : 0;
                    }
                    // the copy of an unstable filter's input would hold the rows it rejects and filter them again on a
                    // rewind
                    Assert.assertFalse(sql + "\n" + plan, hasFilterDirectlyAbove(plan, "rnd_double()<2.0", "Materialize"));
                    // COVERING_ORDERED_SIDE or COVERING_ORDERED_STACKED_SIDE, without the sides whose topmost WHERE
                    // copies the rows or reads them as a parallel filter, and without the stream GROUP BY sides, whose
                    // copies testFilteredStreamSideCopiedAboveWhereClauses() checks
                    if ((hasTableSide[1] || hasTableSide[2]) && !hasTableSide[3] && !hasTableSide[4] && !STREAM_SIDE.matcher(sql).find()) {
                        Assert.assertTrue(sql + "\n" + plan, isEveryCopyDirectlyAbove(plan, "rnd_double()<2.0"));
                        copiedAboveOrderedFilter += Chars.contains(plan, "Materialize") ? 1 : 0;
                    }
                }
            }
            Assert.assertTrue(
                    "only " + residualCompiled + " SPLICE and HORIZON JOINs over an unstable residual on a covering-index scan compiled to read it",
                    residualCompiled >= MIN_QUERIES_PER_SHAPE
            );
            for (int k = 0; k < tableSides.length; k++) {
                Assert.assertTrue(
                        "only " + tableSideCompiled[k] + " SPLICE and HORIZON JOINs over the side " + tableSides[k] + " compiled to read its covering-index scan",
                        tableSideCompiled[k] >= MIN_QUERIES_PER_SHAPE
                );
            }
            Assert.assertTrue(
                    "only " + copiedAboveOrderedFilter + " SPLICE and HORIZON JOINs over an unstable WHERE above an ORDER BY copied its rows above its filter",
                    copiedAboveOrderedFilter >= MIN_QUERIES_PER_SHAPE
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
                "the generator produced " + count + " queries with" + join + "over the side " + side + " in " + corpus.size() + " queries",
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

    // Whether a line of the plan directly above one that starts with `child`, one level deeper, is a filter that
    // contains `filter`.
    private static boolean hasFilterDirectlyAbove(CharSequence plan, String filter, String child) {
        final String[] lines = plan.toString().split("\n");
        for (int i = 0; i + 1 < lines.length; i++) {
            final int indent = lines[i].indexOf("Filter filter: ");
            if (indent > -1 && lines[i].contains(filter) && lines[i + 1].startsWith(" ".repeat(indent + 4) + child)) {
                return true;
            }
        }
        return false;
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

    // Whether every copy in the plan reads a filter that contains `filter` directly below it.
    private static boolean isEveryCopyDirectlyAbove(CharSequence plan, String filter) {
        final String[] lines = plan.toString().split("\n");
        for (int i = 0; i < lines.length; i++) {
            final int indent = lines[i].indexOf("Materialize");
            if (indent > -1 && (i + 1 == lines.length
                    || !lines[i + 1].startsWith(" ".repeat(indent + 4) + "Filter filter: ")
                    || !lines[i + 1].contains(filter))) {
                return false;
            }
        }
        return true;
    }

    // Whether every copy in the plan is a child of a SPLICE JOIN, as the copy that the join makes of a whole side is.
    // The parent of a node is the closest line above it that is indented one level less.
    private static boolean isEveryCopyReadBySpliceJoin(CharSequence plan) {
        final String[] lines = plan.toString().split("\n");
        for (int i = 0; i < lines.length; i++) {
            final int indent = lines[i].indexOf("Materialize");
            if (indent > -1) {
                final int parentIndent = indent - 4;
                int parent = i - 1;
                while (parent > -1 && !(parentIndent > -1
                        && lines[parent].length() > parentIndent
                        && lines[parent].startsWith(" ".repeat(parentIndent))
                        && lines[parent].charAt(parentIndent) != ' ')) {
                    parent--;
                }
                if (parent < 0 || !lines[parent].startsWith("Splice Join", parentIndent)) {
                    return false;
                }
            }
        }
        return true;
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
        return generateCorpus(new Rnd(0x5eed, 0x7041), CORPUS_SIZE);
    }

    // The corpus of `size` queries over the tables of the fuzz run the generator draws.
    private ObjList<String> generateCorpus(Rnd rnd, int size) throws SqlException {
        final FuzzConfig config = new FuzzConfig(rnd);
        final FuzzTableFactory factory = new FuzzTableFactory(config);
        final ObjList<FuzzTable> tables = new ObjList<>();
        for (int i = 0; i < config.getNumTables(); i++) {
            tables.add(factory.create(rnd, "fuzz_t" + i, sql -> execute(sql), AbstractCairoTest::drainWalQueue));
        }
        final ObjList<String> corpus = new ObjList<>();
        for (int i = 0; i < size; i++) {
            corpus.add(QueryGenerator.generate(rnd, tables, null, false, true, true, true, true, true, true, config).sql());
        }
        return corpus;
    }
}
