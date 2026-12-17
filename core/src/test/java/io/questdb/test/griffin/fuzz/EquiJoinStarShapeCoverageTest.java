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
import io.questdb.cairo.sql.NetworkSqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.DefaultSqlExecutionCircuitBreakerConfiguration;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.griffin.fuzz.clauses.EquiJoinClause;
import io.questdb.test.griffin.fuzz.expr.BindContext;
import io.questdb.test.griffin.fuzz.types.DoubleType;
import io.questdb.test.griffin.fuzz.types.IntKeyType;
import io.questdb.test.griffin.fuzz.types.IntType;
import io.questdb.test.griffin.fuzz.types.LongKeyType;
import io.questdb.test.griffin.fuzz.types.SymbolType;
import io.questdb.test.griffin.fuzz.types.TimestampType;
import io.questdb.test.griffin.fuzz.types.VarcharKeyType;
import io.questdb.test.griffin.fuzz.types.VarcharType;
import org.junit.Assert;
import org.junit.Test;

import java.util.HashSet;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Pins the star joins that {@link EquiJoinClause} draws for QueryFuzzTest, whose parallel join axis
 * compares each query with the parallel hash join on and off, in order: joins after the first one,
 * stacked by the operator into stages, of both types in both orders, keyed on the left input or,
 * for mixed plans, on an earlier join's input; duplicate keys in several joins; residuals and
 * post-join filters over later joins; window functions and orders over post-filtered stars; and
 * first joins that may swap their inputs. QueryFuzzTest only proves the queries it happens to draw,
 * so a generator that stops emitting any of these leaves the operator's paths for them unchecked
 * while the run stays green. {@link EquiJoinShapeCoverageTest} pins the shape of a single join.
 * <p>
 * A query that states its LIMIT in one of the generator's LIMIT forms, see
 * {@link EquiJoinClause#limitForm(String)}, is taken apart as the query that the form wraps, whose
 * joins the form's LIMIT reaches; the corpus pins every form over a star.
 * <p>
 * The generator is random, so each assertion runs over a corpus; the seeds are fixed so a failure
 * is reproducible.
 */
public class EquiJoinStarShapeCoverageTest extends AbstractCairoTest {
    private static final Pattern ALIAS = Pattern.compile("\\b(l|r\\d*)\\.");
    // How long a star of the column top budget test may run: a star of 22,801 rows at most runs in well
    // under a second, one that multiplies the column tops of its inputs for minutes.
    private static final long COLUMN_TOP_STAR_TIMEOUT_MILLIS = 60_000;
    private static final int CORPUS_SIZE = 4_000;
    // The table that a join's input reads, as itself or through a sub-query.
    private static final Pattern INPUT_TABLE = Pattern.compile("^(?:\\(SELECT .*? FROM )?(\\w+)");
    // Queries of the corpus that pins the LIMIT forms over stars: the first CORPUS_SIZE queries of
    // the same seed, and four times as many after them. A form takes a star with a LIMIT and one
    // draw in twelve of the forms' generator, and the WHERE that holds no column also takes a query
    // without a WHERE conjunct: about one query in 2,000. CORPUS_SIZE queries hold none for about
    // one seed in ten, so a change to the generator's draws that keeps the form would fail the pin
    // as often; this many hold four or more for every seed of the hundreds tried.
    private static final int LIMIT_FORM_CORPUS_SIZE = 5 * CORPUS_SIZE;
    // Rows that a star over the three tables of the budget test may return when their key columns hold
    // column tops in their first rows: its first join pairs at most every row of its two inputs, and
    // each later join keys on the designated timestamps, see
    // testStarOutputOverColumnTopKeysStaysWithinBudget().
    private static final int MAX_COLUMN_TOP_STAR_ROWS = 151 * 151;
    // Rows that a star query over three fuzz tables of their largest size may return. The fan-out
    // budget keeps the estimate of a query to about 3_600 rows, of which the test's seed draws up to
    // about 4_300; a star without the budget reaches tens of thousands with two joins and hundreds of
    // thousands with three: three joins on the SYMBOL key alone multiply 150 rows by 17 three times.
    private static final int MAX_STAR_ROWS = 10_000;
    private static final Pattern ON_WINDOW_ORDER = Pattern.compile(" OVER \\((?:PARTITION BY \\S+ )?ORDER BY ");
    // Queries the budget test draws, about half of them stars.
    private static final int STAR_BUDGET_DRAWS = 1_000;
    private static final Pattern SINGLE_KEY = Pattern.compile("^(?:l|r\\d*)\\.(?:k|sym|lk|vk)(?:_v)? = (?:l|r\\d*)\\.(?:k|sym|lk|vk)(?:_v)?(?: AND \\(.*)?$");

    @Test
    public void testBareLimitKeepsTheLeftInputUnfiltered() {
        // As for a single join (see EquiJoinShapeCoverageTest), a LIMIT without ORDER BY never
        // meets a filter on the left input, which the optimiser would push the LIMIT into, below the
        // joins (questdb/questdb#7982): an INNER join's residual over the left input alone, which
        // becomes a WHERE conjunct, or a WHERE conjunct over the left input alone.
        final Rnd rnd = new Rnd(0x5eed, 0x7983);
        final ObjList<FuzzTable> tables = tables();
        int bareStars = 0;
        int orderedOverFilteredLeft = 0;
        for (int i = 0; i < CORPUS_SIZE; i++) {
            final String sql = EquiJoinClause.generate(rnd, tables.getQuick(0), tables.getQuick(1), tables, null, false).sql();
            if (!Pattern.compile(" LIMIT (?:\\d+, )?-?\\d+$").matcher(sql).find()) {
                continue;
            }
            final Query query = new Query(sql);
            final boolean isLeftFiltered = query.isLeftProjectionFiltered() || query.hasLeftOnlyCondition();
            if (query.orderBy != null) {
                orderedOverFilteredLeft += isLeftFiltered ? 1 : 0;
                continue;
            }
            Assert.assertFalse("a bare LIMIT over a filtered left input: " + sql, isLeftFiltered);
            // A LIMIT stated on the star itself: a LIMIT form, which reaches the joins from outside
            // their own query, has pins of its own.
            bareStars += query.joins.size() > 1 && query.limitForm == EquiJoinClause.LIMIT_FORM_NONE ? 1 : 0;
        }
        Assert.assertTrue("bare LIMIT over stars: " + bareStars, bareStars > 0);
        Assert.assertTrue("ordered LIMIT over a filtered left input: " + orderedOverFilteredLeft, orderedOverFilteredLeft > 0);
    }

    @Test
    public void testBindFormDrawsTheSameRandomSequence() {
        // QueryFuzzTest regenerates a query with a BindContext from the same rnd state and needs
        // the same query back, so building the bind form must not draw anything extra: the joins,
        // their types, aliases and keys, the window functions, the order and the LIMIT form stay
        // the same.
        final ObjList<FuzzTable> tables = tables();
        final Rnd literalRnd = new Rnd(0x5eed, 0x9507);
        final Rnd bindRnd = new Rnd(0x5eed, 0x9507);
        int bound = 0;
        int boundStars = 0;
        for (int i = 0; i < CORPUS_SIZE; i++) {
            final GeneratedQuery literal = EquiJoinClause.generate(literalRnd, tables.getQuick(1), tables.getQuick(2), tables, null, false);
            final BindContext ctx = new BindContext(new Rnd(i, i), 50);
            final GeneratedQuery bind = EquiJoinClause.generate(bindRnd, tables.getQuick(1), tables.getQuick(2), tables, ctx, false);
            Assert.assertEquals("query " + i + ": " + literal.sql(), literalRnd.getSeed0(), bindRnd.getSeed0());
            Assert.assertEquals("query " + i + ": " + literal.sql(), literalRnd.getSeed1(), bindRnd.getSeed1());
            Assert.assertEquals(literal.deterministic(), bind.deterministic());
            final Query literalQuery = new Query(literal.sql());
            final Query bindQuery = new Query(bind.sql());
            // The LIMIT forms draw from a generator of their own, which the seeds above do not
            // show, and Query reads the query that a form wraps: both forms of the query take the
            // same LIMIT form, with the same ASOF or LT join, keyed and under a TOLERANCE alike.
            Assert.assertEquals(literal.sql(), literalQuery.limitForm, bindQuery.limitForm);
            Assert.assertEquals(literal.sql(), EquiJoinClause.limitFormText(literal.sql()), EquiJoinClause.limitFormText(bind.sql()));
            Assert.assertEquals(literal.sql(), literalQuery.joins.size(), bindQuery.joins.size());
            for (int j = 0, n = literalQuery.joins.size(); j < n; j++) {
                final Join literalJoin = literalQuery.joins.getQuick(j);
                final Join bindJoin = bindQuery.joins.getQuick(j);
                Assert.assertEquals(literal.sql(), literalJoin.isLeftJoin, bindJoin.isLeftJoin);
                Assert.assertEquals(literal.sql(), literalJoin.alias, bindJoin.alias);
                Assert.assertEquals(literal.sql(), literalJoin.key(), bindJoin.key());
            }
            Assert.assertEquals(literal.sql(), literalQuery.windows(), bindQuery.windows());
            Assert.assertEquals(literal.sql(), literalQuery.orderBy, bindQuery.orderBy);
            if (ctx.getBindValues().size() > 0) {
                bound++;
                boundStars += literalQuery.joins.size() > 1 ? 1 : 0;
            }
        }
        Assert.assertTrue("no query bound a value", bound > 0);
        Assert.assertTrue("no star bound a value", boundStars > 0);
    }

    @Test
    public void testColumnTopsKeepTheDraws() {
        // FuzzTableFactory draws the storage shapes from a generator of their own, so that a seed makes
        // the same draws whatever shapes its tables take, and QueryFuzzTest regenerates a query from
        // the same state for its bind and spelling forms. A later join that keys on the designated
        // timestamps in place of a key over column tops, see testLaterJoinsKeyOffColumnTops(), draws
        // the key it replaces all the same: the generator ends every query in the same state over
        // tables with column tops as over their plain twins, and the two queries differ in the keys of
        // such joins alone.
        final ObjList<FuzzTable> tables = columnTopTables();
        final ObjList<FuzzTable> twins = tables();
        final Rnd rnd = new Rnd(0x5eed, 0xc07a);
        final Rnd twinRnd = new Rnd(0x5eed, 0xc07a);
        int differing = 0;
        for (int i = 0; i < CORPUS_SIZE; i++) {
            final String sql = EquiJoinClause.generate(rnd, tables.getQuick(rnd.nextInt(3)), tables.getQuick(rnd.nextInt(3)), tables, null, false).sql();
            final String twinSql = EquiJoinClause.generate(twinRnd, twins.getQuick(twinRnd.nextInt(3)), twins.getQuick(twinRnd.nextInt(3)), twins, null, false).sql();
            Assert.assertEquals(sql, twinRnd.getSeed0(), rnd.getSeed0());
            Assert.assertEquals(sql, twinRnd.getSeed1(), rnd.getSeed1());
            final Query query = new Query(sql);
            final Query twin = new Query(twinSql);
            Assert.assertEquals(sql, twin.joins.size(), query.joins.size());
            // The twin's text, with the timestamps' key in place of each later join's key that differs.
            String expected = twinSql;
            for (int j = 1, n = twin.joins.size(); j < n; j++) {
                final Join twinJoin = twin.joins.getQuick(j);
                final String key = query.joins.getQuick(j).key();
                if (!key.equals(twinJoin.key())) {
                    Assert.assertEquals(sql, tsKey(twinJoin), key);
                    expected = expected.replace(' ' + twinJoin.alias + " ON " + twinJoin.key(), ' ' + twinJoin.alias + " ON " + key);
                }
            }
            Assert.assertEquals(expected, sql);
            differing += sql.equals(twinSql) ? 0 : 1;
        }
        Assert.assertTrue("queries that key a later join on the timestamps in place of column tops: " + differing, differing > 0);
    }

    @Test
    public void testCorpusCoversEveryStarForm() {
        final ObjList<Query> corpus = corpus(CORPUS_SIZE);
        // Stars of every length up to the most joins, and both join types after either.
        for (int joins = 1; joins <= EquiJoinClause.MAX_JOINS; joins++) {
            final int n = joins;
            assertCorpusHas(corpus, joins + " joins", q -> q.joins.size() == n);
        }
        assertCorpusHas(corpus, "a LEFT join after an INNER one", q -> q.hasJoinPair(false, true));
        assertCorpusHas(corpus, "an INNER join after a LEFT one", q -> q.hasJoinPair(true, false));
        assertCorpusHas(corpus, "INNER joins only", q -> q.joins.size() > 2 && q.countJoins(true) == 0);
        assertCorpusHas(corpus, "LEFT joins only", q -> q.joins.size() > 2 && q.countJoins(true) == q.joins.size());
        // Later joins keyed on the left input, the star the operator stacks, on every key kind; and
        // now and then on an earlier join's input, a snowflake that keeps the ordinary join.
        for (String column : new String[]{"k", "sym", "lk", "vk", "ts"}) {
            assertCorpusHas(corpus, "a later join keyed on the left input's " + column, q -> q.hasLaterKey(column, true));
        }
        assertCorpusHas(corpus, "a later join on a composite key", q -> q.hasLaterJoin(j -> j.key().contains(" AND ")));
        assertCorpusHas(corpus, "a later join keyed on an earlier join's input", q -> q.hasLaterKey(null, false));
        // Duplicate keys: two joins of one star on a single key column, whose builds repeat it.
        assertCorpusHas(corpus, "two joins on single-column keys", q -> q.countSingleKeyJoins() >= 2);
        assertCorpusHas(corpus, "three joins on single-column keys", q -> q.countSingleKeyJoins() >= 3);
        // The inputs of later joins.
        assertCorpusHas(corpus, "a later join over a narrowed dimension", q -> q.hasLaterJoin(j -> j.input.matches("\\(SELECT \\* FROM t[012] WHERE ts < '2024-01-01T0[1-6]:00:00.000000Z'\\)")));
        assertCorpusHas(corpus, "a later join over a filtered projection", q -> q.hasLaterJoin(j -> j.input.matches("\\(SELECT .* FROM t[012] WHERE .*\\)") && !j.input.startsWith("(SELECT * ")));
        assertCorpusHas(corpus, "a later join over a LIMIT barrier", q -> q.hasLaterJoin(j -> j.input.matches("\\(SELECT \\* FROM t[012] LIMIT \\d+\\)")));
        assertCorpusHas(corpus, "a later join over the left input's table", q -> q.hasLaterJoin(j -> j.input.equals(q.leftInput)));
        // Residuals of later joins: over the left input, over the join's own input, over both, and
        // over the join's input and an earlier join's, which reads that stage's payload.
        assertCorpusHas(corpus, "a later LEFT join's residual over the left input", q -> q.hasLaterResidual(true, Set.of("l")));
        assertCorpusHas(corpus, "a later LEFT join's residual over the left input and its own", q -> q.hasLaterResidualOverOwnAnd(true, "l"));
        assertCorpusHas(corpus, "a later LEFT join's residual over an earlier join's input and its own", q -> q.hasLaterResidualOverOwnAnd(true, "r"));
        assertCorpusHas(corpus, "a later INNER join's residual over an earlier join's input and its own", q -> q.hasLaterResidualOverOwnAnd(false, "r"));
        // Residuals of later LEFT joins over their master rows alone, which run once per master row
        // with a match: over an earlier join's input, and over the left input and an earlier join's.
        assertCorpusHas(corpus, "a later LEFT join's residual over an earlier join's input alone", q -> q.hasLaterResidualOverMaster(false));
        assertCorpusHas(corpus, "a later LEFT join's residual over the left input and an earlier join's input", q -> q.hasLaterResidualOverMaster(true));
        // A LEFT join's residual over its own input alone, which the join's build runs whole: on a
        // later join, and on a join that no later residual or post-join filter follows, whose stage
        // then hands its chains to the consumer.
        assertCorpusHas(corpus, "a later LEFT join's residual over its own input alone", q -> q.hasLaterJoin(j -> j.isLeftJoin && j.residual() != null && aliases(j.residual()).equals(Set.of(j.alias))));
        assertCorpusHas(corpus, "a LEFT join's residual over its own input alone with no later residual or post-join filter", Query::hasLastResidualOverOwnInput);
        // Post-join filters of later joins: a WHERE conjunct over a later join's input and another
        // input, or over a later LEFT join's input alone, and the misses of a later LEFT join.
        assertCorpusHas(corpus, "a post-join filter over a later join and the left input", q -> q.hasLaterPostFilter("l"));
        assertCorpusHas(corpus, "a post-join filter over two joined inputs", q -> q.hasLaterPostFilter("r"));
        assertCorpusHas(corpus, "a later LEFT join's misses alone", q -> q.hasConjunct("\\(r\\d+\\.k(?:_v)? IS NULL\\)"));
        assertCorpusHas(corpus, "an interval over a later join's input", q -> q.hasConjunct("\\(r\\d+\\.ts >= '2024-01-.*"));
        // Window functions over the joined rows, in every order the generator draws.
        for (String function : new String[]{"row_number()", "rank()", "dense_rank()", "count(*)", "sum(", "lag(", "first_value("}) {
            assertCorpusHas(corpus, "the window function " + function, q -> q.windows().contains(function));
        }
        assertCorpusHas(corpus, "a window without an order", q -> q.windows().contains(" OVER ()") || q.windows().matches(".* OVER \\(PARTITION BY \\S+\\).*"));
        assertCorpusHas(corpus, "a partitioned window", q -> q.windows().contains(" OVER (PARTITION BY "));
        assertCorpusHas(corpus, "a window in the left input's order", q -> q.windows().matches(".*ORDER BY l\\.ts\\).*"));
        assertCorpusHas(corpus, "a window in the left input's order descending", q -> q.windows().contains("ORDER BY l.ts DESC)"));
        assertCorpusHas(corpus, "a window in a joined input's order", q -> q.windows().matches(".*ORDER BY r\\d*\\.ts.*"));
        // Section 13 item 1 of the design: post-filtered stars under ORDER BY and under window
        // functions, which ask the joined rows for their order.
        assertCorpusHas(corpus, "a post-filtered star under a window function in the left input's order",
                q -> q.joins.size() > 1 && q.hasPostFilter() && ON_WINDOW_ORDER.matcher(q.select).find() && q.windows().contains("ORDER BY l.ts"));
        assertCorpusHas(corpus, "a post-filtered star under a window function without an order",
                q -> q.joins.size() > 1 && q.hasPostFilter() && q.windows().contains(" OVER ()"));
        assertCorpusHas(corpus, "a post-filtered star under ORDER BY the left input's timestamp",
                q -> q.joins.size() > 1 && q.hasPostFilter() && "l.ts".equals(q.orderBy));
        assertCorpusHas(corpus, "a post-filtered star under ORDER BY the left input's timestamp descending",
                q -> q.joins.size() > 1 && q.hasPostFilter() && "l.ts DESC".equals(q.orderBy));
        assertCorpusHas(corpus, "a post-filtered star under ORDER BY a window function",
                q -> q.joins.size() > 1 && q.hasPostFilter() && q.orderBy != null && q.orderBy.startsWith("c") && q.windowAliases().contains(q.orderBy.split(" ")[0]));
        // Limits stated on stars themselves.
        assertCorpusHas(corpus, "a LIMIT over a star", q -> q.joins.size() > 1 && q.limitForm == EquiJoinClause.LIMIT_FORM_NONE && q.limit != null && !q.limit.startsWith("-"));
        assertCorpusHas(corpus, "a negative LIMIT over a star", q -> q.joins.size() > 1 && q.limitForm == EquiJoinClause.LIMIT_FORM_NONE && q.limit != null && q.limit.startsWith("-"));
        assertCorpusHas(corpus, "a range LIMIT over a star", q -> q.joins.size() > 1 && q.limitForm == EquiJoinClause.LIMIT_FORM_NONE && q.limit != null && q.limit.contains(", "));
        // Every LIMIT form over a star, whose LIMIT reaches the star's joins from outside their own
        // query, or through an operator over them. The forms are the rarest of the pins, so they
        // read a longer corpus, see LIMIT_FORM_CORPUS_SIZE.
        final ObjList<Query> limitFormCorpus = corpus(LIMIT_FORM_CORPUS_SIZE);
        assertCorpusHas(limitFormCorpus, "a LIMIT over a sub-query of a star", q -> q.joins.size() > 1 && q.limitForm == EquiJoinClause.LIMIT_FORM_SUB_QUERY);
        assertCorpusHas(limitFormCorpus, "a LIMIT over a CTE of a star", q -> q.joins.size() > 1 && q.limitForm == EquiJoinClause.LIMIT_FORM_CTE);
        assertCorpusHas(limitFormCorpus, "a LIMIT over a UNION ALL of a star with itself", q -> q.joins.size() > 1 && q.limitForm == EquiJoinClause.LIMIT_FORM_UNION_ALL);
        assertCorpusHas(limitFormCorpus, "a LIMIT over an ASOF join whose master is a star", q -> q.joins.size() > 1 && q.limitForm == EquiJoinClause.LIMIT_FORM_AS_OF);
        assertCorpusHas(limitFormCorpus, "a LIMIT over an LT join whose master is a star", q -> q.joins.size() > 1 && q.limitForm == EquiJoinClause.LIMIT_FORM_LT);
        assertCorpusHas(limitFormCorpus, "a LIMIT over a star under a WHERE that holds no column", q -> q.joins.size() > 1 && q.limitForm == EquiJoinClause.LIMIT_FORM_RUNTIME_CONSTANT_FILTER);
        // The same forms without a LIMIT, through which the rows that a client reads first reach the
        // star's joins.
        assertCorpusHas(limitFormCorpus, "a sub-query of a star without a LIMIT", q -> q.joins.size() > 1 && q.limitForm == EquiJoinClause.LIMIT_FORM_SUB_QUERY && q.limit == null);
        assertCorpusHas(limitFormCorpus, "a CTE of a star without a LIMIT", q -> q.joins.size() > 1 && q.limitForm == EquiJoinClause.LIMIT_FORM_CTE && q.limit == null);
        assertCorpusHas(limitFormCorpus, "a UNION ALL of a star with itself without a LIMIT", q -> q.joins.size() > 1 && q.limitForm == EquiJoinClause.LIMIT_FORM_UNION_ALL && q.limit == null);
        assertCorpusHas(limitFormCorpus, "an ASOF join whose master is a star without a LIMIT", q -> q.joins.size() > 1 && q.limitForm == EquiJoinClause.LIMIT_FORM_AS_OF && q.limit == null);
        assertCorpusHas(limitFormCorpus, "an LT join whose master is a star without a LIMIT", q -> q.joins.size() > 1 && q.limitForm == EquiJoinClause.LIMIT_FORM_LT && q.limit == null);
        assertCorpusHas(limitFormCorpus, "a star under a WHERE that holds no column without a LIMIT", q -> q.joins.size() > 1 && q.limitForm == EquiJoinClause.LIMIT_FORM_RUNTIME_CONSTANT_FILTER && q.limit == null);
    }

    @Test
    public void testFirstJoinsSwapBothWays() {
        // The INNER first joins that may swap their inputs at execution: two unfiltered tables, no
        // condition that the optimiser hands to either input's scan, and no interval on either.
        // They come over a pair of distinct tables, in both orders, whose sizes differ (see
        // FuzzConfig.getTableRows()), and over one table joined with itself, whose sizes are equal.
        final ObjList<Query> corpus = corpus(CORPUS_SIZE);
        final Set<String> pairs = new HashSet<>();
        int selfJoins = 0;
        int stars = 0;
        int ordered = 0;
        int unordered = 0;
        for (int i = 0, n = corpus.size(); i < n; i++) {
            final Query q = corpus.getQuick(i);
            // A LIMIT form puts a parent over the joins that may ask the joined rows for their order
            // itself, as an ASOF or LT join does, which the classification by order below does not
            // model.
            if (q.limitForm != EquiJoinClause.LIMIT_FORM_NONE || !q.isSwapCandidateShape()) {
                continue;
            }
            final String right = q.joins.getQuick(0).input;
            if (right.equals(q.leftInput)) {
                selfJoins++;
            } else {
                pairs.add(q.leftInput + '/' + right);
            }
            stars += q.joins.size() > 1 ? 1 : 0;
            // A parent that asks the joined rows for their order keeps the inputs; one that does not
            // lets the sizes decide.
            final boolean isOrdered = "l.ts".equals(q.orderBy) || "l.ts DESC".equals(q.orderBy) || ON_WINDOW_ORDER.matcher(q.select).find();
            ordered += isOrdered ? 1 : 0;
            unordered += isOrdered ? 0 : 1;
        }
        Assert.assertTrue("self-joins: " + selfJoins, selfJoins > 0);
        for (String pair : new String[]{"t0/t1", "t1/t0", "t0/t2", "t2/t0", "t1/t2", "t2/t1"}) {
            Assert.assertTrue("no swap-prone first join of " + pair + " in " + pairs, pairs.contains(pair));
        }
        Assert.assertTrue("swap-prone stars: " + stars, stars > 0);
        Assert.assertTrue("swap-prone joins under an order: " + ordered, ordered > 0);
        Assert.assertTrue("swap-prone joins without an order: " + unordered, unordered > 0);
        // A third of the INNER first joins of the star generator are swap-prone, a sixth of all.
        Assert.assertTrue("swap-prone joins: " + (stars + selfJoins), unordered + ordered > CORPUS_SIZE / 12);
    }

    @Test
    public void testLaterJoinsKeyOffColumnTops() {
        // A later join never keys on a column that its input's table adds late, see FuzzStorage: the
        // first rows of the table hold NULL column tops of it, which match every NULL of the key's
        // source, and stacked joins over them multiply the rows of a star far past the fan-out budget.
        // Where the same seed over plain twins of the tables keys a later join on such a column, the
        // join keys on the designated timestamps instead, on every key column. It keeps its key over a
        // column that its input's table holds from the first row, whether the key's source holds column
        // tops or the input's table adds other columns late, so stacked stages still probe column
        // tops. The first join keeps its key over column tops on either side.
        final ObjList<FuzzTable> tables = columnTopTables();
        final ObjList<FuzzTable> twins = tables();
        final FuzzTable lateIntAndSymbolKeys = tables.getQuick(0);
        final FuzzTable plain = tables.getQuick(2);
        final Rnd rnd = new Rnd(0x5eed, 0xc07a);
        final Rnd twinRnd = new Rnd(0x5eed, 0xc07a);
        final Set<String> replacedColumns = new HashSet<>();
        int firstOverInputColumnTops = 0;
        int firstOverLeftColumnTops = 0;
        int keptOverLeftColumnTops = 0;
        int keptOverColumnFromFirstRow = 0;
        for (int i = 0; i < CORPUS_SIZE; i++) {
            final Query query = new Query(EquiJoinClause.generate(rnd, tables.getQuick(rnd.nextInt(3)), tables.getQuick(rnd.nextInt(3)), tables, null, false).sql());
            final Query twin = new Query(EquiJoinClause.generate(twinRnd, twins.getQuick(twinRnd.nextInt(3)), twins.getQuick(twinRnd.nextInt(3)), twins, null, false).sql());
            Assert.assertEquals(query.sql, twin.joins.size(), query.joins.size());
            // A null table: an input whose name FuzzNames garbled, which reads no table.
            final FuzzTable left = tableOf(tables, query.leftInput);
            final Join first = query.joins.getQuick(0);
            final FuzzTable firstRight = tableOf(tables, first.input);
            Assert.assertEquals(query.sql, twin.joins.getQuick(0).key(), first.key());
            firstOverInputColumnTops += firstRight != null && !lateColumns(firstRight, first.keyColumns(first.alias)).isEmpty() ? 1 : 0;
            firstOverLeftColumnTops += left != null && !lateColumns(left, first.keyColumns("l")).isEmpty() ? 1 : 0;
            for (int j = 1, n = query.joins.size(); j < n; j++) {
                final Join join = query.joins.getQuick(j);
                final FuzzTable table = tableOf(tables, join.input);
                if (table == null) {
                    continue;
                }
                Assert.assertEquals(query.sql, Set.of(), lateColumns(table, join.keyColumns(join.alias)));
                final Join twinJoin = twin.joins.getQuick(j);
                final Set<String> replaced = lateColumns(table, twinJoin.keyColumns(join.alias));
                if (replaced.isEmpty()) {
                    Assert.assertEquals(query.sql, twinJoin.key(), join.key());
                    keptOverLeftColumnTops += left == lateIntAndSymbolKeys && table == plain && join.isKeyedOn("k") ? 1 : 0;
                    keptOverColumnFromFirstRow += table == lateIntAndSymbolKeys && join.isKeyedOn("lk") ? 1 : 0;
                } else {
                    Assert.assertEquals(query.sql, tsKey(twinJoin), join.key());
                    replacedColumns.addAll(replaced);
                }
            }
        }
        for (String column : new String[]{"k", "sym", "lk", "vk"}) {
            Assert.assertTrue("no later join keyed on the timestamps in place of the column tops of " + column + ", only of " + replacedColumns,
                    replacedColumns.contains(column));
        }
        Assert.assertTrue("first joins over column tops of their input: " + firstOverInputColumnTops, firstOverInputColumnTops > 0);
        Assert.assertTrue("first joins over column tops of the left input: " + firstOverLeftColumnTops, firstOverLeftColumnTops > 0);
        Assert.assertTrue("later joins of t2 keyed on the INT key of a left input of t0: " + keptOverLeftColumnTops, keptOverLeftColumnTops > 0);
        Assert.assertTrue("later joins of t0 keyed on the LONG key: " + keptOverColumnFromFirstRow, keptOverColumnFromFirstRow > 0);
    }

    @Test
    public void testLaterJoinsKeyOffCompositesOverOneLateColumn() {
        // A composite key reads two key columns of its input: k and sym, lk and vk, or k and lk. A later
        // join on such a key keys on the designated timestamps when its input's table adds either column
        // late, see testLaterJoinsKeyOffColumnTops(), whose tables add k with sym and lk with vk: there
        // the first two composites are late in both columns or in neither. Here t0 adds k and vk late and
        // t1 lk and sym, so that each composite meets each of its columns as the only late one.
        final ObjList<FuzzTable> tables = new ObjList<>();
        tables.add(columnTopTable("t0", 111, "k", "vk"));
        tables.add(columnTopTable("t1", 112, "lk", "sym"));
        tables.add(table("t2"));
        final ObjList<FuzzTable> twins = tables();
        final Rnd rnd = new Rnd(0x5eed, 0xc07a);
        final Rnd twinRnd = new Rnd(0x5eed, 0xc07a);
        // The composites that later joins keyed on the timestamps in place of, as "<the late column>
        // late, <the other column> not".
        final Set<String> replaced = new HashSet<>();
        for (int i = 0; i < CORPUS_SIZE; i++) {
            final Query query = new Query(EquiJoinClause.generate(rnd, tables.getQuick(rnd.nextInt(3)), tables.getQuick(rnd.nextInt(3)), tables, null, false).sql());
            final Query twin = new Query(EquiJoinClause.generate(twinRnd, twins.getQuick(twinRnd.nextInt(3)), twins.getQuick(twinRnd.nextInt(3)), twins, null, false).sql());
            Assert.assertEquals(query.sql, twin.joins.size(), query.joins.size());
            for (int j = 1, n = query.joins.size(); j < n; j++) {
                final Join join = query.joins.getQuick(j);
                // A null table: an input whose name FuzzNames garbled, which reads no table.
                final FuzzTable table = tableOf(tables, join.input);
                final Join twinJoin = twin.joins.getQuick(j);
                final Set<String> keyColumns = twinJoin.keyColumns(join.alias);
                if (table == null || keyColumns.size() != 2) {
                    continue;
                }
                final Set<String> late = lateColumns(table, keyColumns);
                if (late.size() == 1) {
                    Assert.assertEquals(query.sql, tsKey(twinJoin), join.key());
                    keyColumns.removeAll(late);
                    replaced.add(late.iterator().next() + " late, " + keyColumns.iterator().next() + " not");
                }
            }
        }
        for (String composite : new String[]{"k late, sym not", "sym late, k not", "lk late, vk not", "vk late, lk not", "k late, lk not", "lk late, k not"}) {
            Assert.assertTrue("no later join keyed on the timestamps in place of a composite key with " + composite + ", only of " + replaced,
                    replaced.contains(composite));
        }
    }

    @Test
    public void testSingleJoinDrawsNoStar() {
        // The single join keeps the shape EquiJoinShapeCoverageTest pins: one join, no window. The
        // ASOF or LT join of a LIMIT form goes with the form, which Query leaves out.
        final Rnd rnd = new Rnd(0x5eed, 0xe7a3);
        final ObjList<FuzzTable> tables = tables();
        for (int i = 0; i < CORPUS_SIZE; i++) {
            final GeneratedQuery query = EquiJoinClause.generate(rnd, tables.getQuick(0), tables.getQuick(1), null, false);
            final Query q = new Query(query.sql());
            Assert.assertEquals(query.sql(), 1, q.joins.size());
            Assert.assertEquals(query.sql(), "", q.windows());
        }
    }

    @Test
    public void testStarOutputOverColumnTopKeysStaysWithinBudget() throws Exception {
        // The tables and draws of testStarOutputStaysWithinBudget(), but each table gains its four key
        // columns by ALTER TABLE ADD COLUMN after the first three quarters of its rows, as
        // FuzzTableFactory adds the late columns of a table with column tops: those rows hold NULL
        // keys, which match each other. The first join of a star pairs at most every row of its two
        // inputs, 151 x 151, and every later join keys on the designated timestamps, in place of the
        // column tops or as drawn, which match one row at most, since the timestamps of a table are
        // unique: no star returns more than MAX_COLUMN_TOP_STAR_ROWS rows, of which a UNION ALL form
        // returns two copies. A first join on one key column without a filter still pairs the 111 x 111
        // column tops or more. Each star runs under a timeout, and the test stops reading it past the
        // bound, so that a star that multiplies its column tops fails the test rather than run for
        // minutes.
        assertMemoryLeak(() -> {
            final ObjList<FuzzTable> tables = new ObjList<>();
            for (int i = 0; i < 3; i++) {
                final int rows = 149 + i;
                final FuzzTable table = columnTopTable("t" + i, rows * 3 / 4, "sym", "k", "lk", "vk");
                createColumnTopTable(table, rows);
                tables.add(table);
            }
            final SqlExecutionCircuitBreaker previousBreaker = sqlExecutionContext.getCircuitBreaker();
            try (NetworkSqlExecutionCircuitBreaker breaker = new NetworkSqlExecutionCircuitBreaker(engine, new DefaultSqlExecutionCircuitBreakerConfiguration() {
                @Override
                public long getQueryTimeout() {
                    return COLUMN_TOP_STAR_TIMEOUT_MILLIS;
                }
            })) {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
                final Rnd rnd = new Rnd(0x5eed, 0xb0d6);
                int stars = 0;
                long maxRows = 0;
                for (int i = 0; i < STAR_BUDGET_DRAWS; i++) {
                    final String sql = EquiJoinClause.generate(rnd, tables.getQuick(rnd.nextInt(3)), tables.getQuick(rnd.nextInt(3)), tables, null, false).sql();
                    final Query q = new Query(sql);
                    if (q.joins.size() < 2) {
                        continue;
                    }
                    final int copies = q.limitForm == EquiJoinClause.LIMIT_FORM_UNION_ALL ? 2 : 1;
                    long rows = 0;
                    breaker.resetTimer();
                    try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        while (cursor.hasNext()) {
                            if (++rows > (long) copies * MAX_COLUMN_TOP_STAR_ROWS) {
                                Assert.fail("more than " + MAX_COLUMN_TOP_STAR_ROWS + " rows per copy of the star: " + sql);
                            }
                        }
                    } catch (SqlException e) {
                        // A generated condition that does not compile fails the query in every plan.
                        continue;
                    } catch (CairoException e) {
                        // The timeout, among others.
                        throw new AssertionError(sql, e);
                    }
                    stars++;
                    maxRows = Math.max(maxRows, rows / copies);
                }
                Assert.assertTrue("stars: " + stars, stars > STAR_BUDGET_DRAWS / 4);
                Assert.assertTrue("max rows: " + maxRows, maxRows > 10_000);
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previousBreaker);
            }
        });
    }

    @Test
    public void testStarOutputStaysWithinBudget() throws Exception {
        // Three tables shaped as the fuzz tables are, at their largest: 149, 150 and 151 rows of
        // the same key columns, drawn by the same rnd calls. No star the generator draws over them
        // returns more than MAX_STAR_ROWS rows, while a star with duplicate keys in two joins still
        // returns more rows than its left input holds. A star in a LIMIT form, with or without its
        // LIMIT, runs in that form, and a UNION ALL form returns the star's rows twice, of which the
        // budget bounds one copy.
        assertMemoryLeak(() -> {
            final ObjList<FuzzTable> tables = tables();
            for (int i = 0; i < tables.size(); i++) {
                final StringBuilder ddl = new StringBuilder("CREATE TABLE t").append(i).append(" AS (SELECT ");
                final ObjList<FuzzColumn> columns = tables.getQuick(i).getColumns();
                for (int c = 0, n = columns.size(); c < n; c++) {
                    final FuzzColumn column = columns.getQuick(c);
                    if (c > 0) {
                        ddl.append(", ");
                    }
                    ddl.append(column.getName().equals("ts") ? "timestamp_sequence('2024-01-01', 1_800_000_000L)" : column.getType().getRndCall())
                            .append(' ').append(column.getName());
                }
                ddl.append(" FROM long_sequence(").append(149 + i).append(")) TIMESTAMP(ts) PARTITION BY DAY");
                execute(ddl.toString());
            }
            final Rnd rnd = new Rnd(0x5eed, 0xb0d6);
            int stars = 0;
            long maxRows = 0;
            int multiplied = 0;
            for (int i = 0; i < STAR_BUDGET_DRAWS; i++) {
                final String sql = EquiJoinClause.generate(rnd, tables.getQuick(rnd.nextInt(3)), tables.getQuick(rnd.nextInt(3)), tables, null, false).sql();
                final Query q = new Query(sql);
                if (q.joins.size() < 2) {
                    continue;
                }
                long rows = 0;
                try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    while (cursor.hasNext()) {
                        rows++;
                    }
                } catch (SqlException e) {
                    // A generated condition that does not compile fails the query in every plan.
                    continue;
                }
                stars++;
                final long starRows = q.limitForm == EquiJoinClause.LIMIT_FORM_UNION_ALL ? rows / 2 : rows;
                maxRows = Math.max(maxRows, starRows);
                multiplied += q.countSingleKeyJoins() >= 2 && starRows > 151 ? 1 : 0;
                Assert.assertTrue(rows + " rows: " + sql, starRows <= MAX_STAR_ROWS);
            }
            Assert.assertTrue("stars: " + stars, stars > STAR_BUDGET_DRAWS / 4);
            Assert.assertTrue("max rows: " + maxRows, maxRows > 1_000);
            Assert.assertTrue("stars whose duplicate keys multiplied their rows: " + multiplied, multiplied > 0);
        });
    }

    @Test
    public void testWindowsAndLimitsMakeQueryNonDeterministic() {
        // A LIMIT without a total order may keep other rows on the storage shadow, and a window
        // function numbers rows that tie on its order in the order the join returns them, which the
        // shadow may change, so only the parallel join axis compares the rows of such a query.
        final ObjList<FuzzTable> tables = tables();
        final Rnd rnd = new Rnd(0x5eed, 0x1e48);
        int windows = 0;
        int deterministic = 0;
        for (int i = 0; i < CORPUS_SIZE; i++) {
            final GeneratedQuery query = EquiJoinClause.generate(rnd, tables.getQuick(2), tables.getQuick(0), tables, null, false);
            final Query q = new Query(query.sql());
            final boolean hasWindow = !q.windows().isEmpty();
            Assert.assertEquals(query.sql(), q.limit == null && !hasWindow, query.deterministic());
            windows += hasWindow ? 1 : 0;
            deterministic += query.deterministic() ? 1 : 0;
        }
        Assert.assertTrue(windows > 0);
        Assert.assertTrue(deterministic > CORPUS_SIZE / 2);
    }

    private static void assertCorpusHas(ObjList<Query> corpus, String what, java.util.function.Predicate<Query> predicate) {
        for (int i = 0, n = corpus.size(); i < n; i++) {
            if (predicate.test(corpus.getQuick(i))) {
                return;
            }
        }
        Assert.fail("the generator produced no query with " + what + " in " + corpus.size() + " queries");
    }

    private static Set<String> aliases(String condition) {
        final Set<String> aliases = new HashSet<>();
        final Matcher matcher = ALIAS.matcher(condition);
        while (matcher.find()) {
            aliases.add(matcher.group(1));
        }
        return aliases;
    }

    // A table of table()'s columns that adds the given ones late, after its first rows, see FuzzStorage.
    private static FuzzTable columnTopTable(String name, int firstChunkRows, String... lateColumns) {
        final ObjList<String> late = new ObjList<>();
        for (String column : lateColumns) {
            late.add(column);
        }
        return new FuzzTable(name, table(name).getColumns(), "ts", FuzzTableFactory.ParquetMode.NONE, null, null, null,
                new FuzzStorage(true, true, late, firstChunkRows, -1, false));
    }

    // The tables of tables(), of which t0 adds its INT and SYMBOL keys late, t1 its LONG and VARCHAR
    // keys and t2 none.
    private static ObjList<FuzzTable> columnTopTables() {
        final ObjList<FuzzTable> tables = new ObjList<>();
        tables.add(columnTopTable("t0", 111, "k", "sym"));
        tables.add(columnTopTable("t1", 112, "lk", "vk"));
        tables.add(table("t2"));
        return tables;
    }

    // The first queries of the corpus, as many as given: a longer corpus starts with a shorter one.
    private static ObjList<Query> corpus(int size) {
        final Rnd rnd = new Rnd(0x5eed, 0xe7a4);
        final ObjList<FuzzTable> tables = tables();
        final ObjList<Query> corpus = new ObjList<>();
        for (int i = 0; i < size; i++) {
            // The left and the first right table as QueryGenerator picks them: two distinct tables.
            final int left = rnd.nextInt(3);
            final int right = (left + 1 + rnd.nextInt(2)) % 3;
            corpus.add(new Query(EquiJoinClause.generate(rnd, tables.getQuick(left), tables.getQuick(right), tables, null, i % 50 == 0).sql()));
        }
        return corpus;
    }

    // Creates the table with the given rows as FuzzTableFactory creates a table with column tops: its
    // late columns come by ALTER TABLE ADD COLUMN after its first rows, which hold column tops of them,
    // and the rows after them continue the timestamps.
    private static void createColumnTopTable(FuzzTable table, int rows) throws SqlException {
        final FuzzStorage storage = table.getStorage();
        final StringBuilder firstRows = new StringBuilder();
        final StringBuilder laterRows = new StringBuilder();
        final StringBuilder lateColumns = new StringBuilder();
        for (int i = 0, n = table.getColumnCount(); i < n; i++) {
            final FuzzColumn column = table.getColumn(i);
            final String name = column.getName();
            if (storage.isLate(name)) {
                lateColumns.append(", ").append(column.getType().getRndCall()).append(' ').append(name);
            } else if (name.equals("ts")) {
                firstRows.append(", timestamp_sequence('2024-01-01', 1_800_000_000L) ts");
                laterRows.append(", timestamp_sequence('2024-01-01'::TIMESTAMP + ").append(storage.firstChunkRows()).append(" * 1_800_000_000L, 1_800_000_000L) ts");
            } else {
                firstRows.append(", ").append(column.getType().getRndCall()).append(' ').append(name);
                laterRows.append(", ").append(column.getType().getRndCall()).append(' ').append(name);
            }
        }
        execute("CREATE TABLE " + table.getName() + " AS (SELECT " + firstRows.substring(2) + " FROM long_sequence(" + storage.firstChunkRows()
                + ")) TIMESTAMP(ts) PARTITION BY DAY");
        for (int i = 0, n = table.getColumnCount(); i < n; i++) {
            final FuzzColumn column = table.getColumn(i);
            if (storage.isLate(column.getName())) {
                execute("ALTER TABLE " + table.getName() + " ADD COLUMN " + column.getName() + ' ' + column.getType().getDdl());
            }
        }
        execute("INSERT INTO " + table.getName() + " SELECT " + laterRows.substring(2) + lateColumns + " FROM long_sequence("
                + (rows - storage.firstChunkRows()) + ')');
    }

    // The first index of one of the texts at or after the given index outside any parentheses and
    // quotes, or -1.
    private static int indexAtDepthZero(String sql, int from, String... texts) {
        int depth = 0;
        for (int i = from; i < sql.length(); i++) {
            final char c = sql.charAt(i);
            if (c == '\'') {
                i = sql.indexOf('\'', i + 1);
            } else if (c == '(') {
                depth++;
            } else if (c == ')') {
                depth--;
            } else if (depth == 0) {
                for (String text : texts) {
                    if (sql.startsWith(text, i)) {
                        return i;
                    }
                }
            }
        }
        return -1;
    }

    // The columns of the given ones that the table adds late, see FuzzStorage.
    private static Set<String> lateColumns(FuzzTable table, Set<String> columns) {
        final Set<String> late = new HashSet<>();
        for (String column : columns) {
            if (table.getStorage().isLate(column)) {
                late.add(column);
            }
        }
        return late;
    }

    private static FuzzTable table(String name) {
        final ObjList<FuzzColumn> columns = new ObjList<>();
        columns.add(new FuzzColumn("sym", SymbolType.INSTANCE));
        columns.add(new FuzzColumn("k", IntKeyType.INSTANCE));
        columns.add(new FuzzColumn("lk", LongKeyType.INSTANCE));
        columns.add(new FuzzColumn("vk", VarcharKeyType.INSTANCE));
        columns.add(new FuzzColumn("c0", IntType.INSTANCE));
        columns.add(new FuzzColumn("c1", DoubleType.INSTANCE));
        columns.add(new FuzzColumn("c2", VarcharType.INSTANCE));
        columns.add(new FuzzColumn("ts", TimestampType.INSTANCE));
        return new FuzzTable(name, columns, "ts");
    }

    // The table that a join's input reads, or null for an input whose name FuzzNames garbled.
    private static FuzzTable tableOf(ObjList<FuzzTable> tables, String input) {
        final Matcher matcher = INPUT_TABLE.matcher(input);
        Assert.assertTrue(input, matcher.find());
        for (int i = 0, n = tables.size(); i < n; i++) {
            if (tables.getQuick(i).getName().equals(matcher.group(1))) {
                return tables.getQuick(i);
            }
        }
        return null;
    }

    private static ObjList<FuzzTable> tables() {
        final ObjList<FuzzTable> tables = new ObjList<>();
        tables.add(table("t0"));
        tables.add(table("t1"));
        tables.add(table("t2"));
        return tables;
    }

    // The key that the generator writes in place of a later join's key over column tops: the designated
    // timestamps of the key's source and of the join's input.
    private static String tsKey(Join join) {
        for (String alias : aliases(join.key())) {
            if (!alias.equals(join.alias)) {
                return alias + ".ts = " + join.alias + ".ts";
            }
        }
        throw new AssertionError("a key that reads no other input: " + join.on);
    }

    /**
     * One join of a generated query: its type, its input's SQL, its alias and its ON condition.
     */
    private record Join(boolean isLeftJoin, String input, String alias, String on) {
        // True when the key is the given column of the left input against the same column of the
        // join's input.
        boolean isKeyedOn(String column) {
            return keyColumns("l").equals(Set.of(column)) && keyColumns(alias).equals(Set.of(column));
        }

        // The equalities of the ON condition, without its residual.
        String key() {
            final int residual = indexAtDepthZero(on, 0, " AND (");
            return residual < 0 ? on : on.substring(0, residual);
        }

        // The base columns that the key reads off the input of the given alias: a projection that
        // renames a column exposes it as its name with _v.
        Set<String> keyColumns(String inputAlias) {
            final Set<String> columns = new HashSet<>();
            final Matcher matcher = Pattern.compile("\\b" + inputAlias + "\\.(\\w+)").matcher(key());
            while (matcher.find()) {
                final String column = matcher.group(1);
                columns.add(column.endsWith("_v") ? column.substring(0, column.length() - 2) : column);
            }
            return columns;
        }

        // The residual of the ON condition, without its parentheses, or null.
        String residual() {
            final int residual = indexAtDepthZero(on, 0, " AND (");
            return residual < 0 ? null : on.substring(residual + 6, on.length() - 1);
        }
    }

    /**
     * A generated query, taken apart at the top level: the projection, the left input, the joins,
     * the WHERE conjuncts, the ORDER BY and the LIMIT. A query in a LIMIT form is taken apart as
     * the query that the form wraps, see {@link EquiJoinClause#unwrapLimitForm(String)}, and keeps
     * its form in {@code limitForm}.
     */
    private static final class Query {
        final ObjList<String> conjuncts = new ObjList<>();
        final ObjList<Join> joins = new ObjList<>();
        final String leftInput;
        final String limit;
        // One of the LIMIT_FORM_* values of EquiJoinClause.
        final int limitForm;
        final String orderBy;
        final String select;
        final String sql;

        Query(String sql) {
            this.sql = sql;
            limitForm = EquiJoinClause.limitForm(sql);
            final String query = EquiJoinClause.unwrapLimitForm(sql);
            final int from = indexAtDepthZero(query, 0, " FROM ");
            Assert.assertTrue(sql, from > 0);
            select = query.substring("SELECT ".length(), from);
            final int whereAt = indexAtDepthZero(query, from, " WHERE ");
            final int orderAt = indexAtDepthZero(query, from, " ORDER BY ");
            final int limitAt = indexAtDepthZero(query, from, " LIMIT ");
            final int joinsEnd = firstOf(query.length(), whereAt, orderAt, limitAt);
            int at = indexAtDepthZero(query, from, " LEFT JOIN ", " JOIN ");
            Assert.assertTrue(sql, at > 0);
            final String left = query.substring(from + 6, at);
            leftInput = left.substring(0, left.length() - " l".length());
            Assert.assertTrue(sql, left.endsWith(" l"));
            while (at > 0 && at < joinsEnd) {
                final boolean isLeftJoin = query.startsWith(" LEFT JOIN ", at);
                final int inputStart = at + (isLeftJoin ? " LEFT JOIN ".length() : " JOIN ".length());
                final int onAt = indexAtDepthZero(query, inputStart, " ON ");
                final String inputAndAlias = query.substring(inputStart, onAt);
                final int space = inputAndAlias.lastIndexOf(' ');
                int next = indexAtDepthZero(query, onAt + 4, " LEFT JOIN ", " JOIN ");
                if (next < 0 || next > joinsEnd) {
                    next = joinsEnd;
                }
                joins.add(new Join(isLeftJoin, inputAndAlias.substring(0, space), inputAndAlias.substring(space + 1), query.substring(onAt + 4, next)));
                at = next < joinsEnd ? next : -1;
            }
            if (whereAt > 0) {
                final int end = firstOf(query.length(), orderAt, limitAt);
                int open = whereAt + " WHERE ".length();
                if (query.startsWith("test_fault() AND ", open)) {
                    open += "test_fault() AND ".length();
                }
                while (open < end && query.charAt(open) == '(') {
                    final int close = EquiJoinClause.closing(query, open);
                    conjuncts.add(query.substring(open, close + 1));
                    open = close + 1;
                    if (query.startsWith(" AND ", open)) {
                        open += " AND ".length();
                    }
                }
            }
            orderBy = orderAt > 0 ? query.substring(orderAt + " ORDER BY ".length(), limitAt > 0 ? limitAt : query.length()) : null;
            limit = limitAt > 0 ? query.substring(limitAt + " LIMIT ".length()) : null;
        }

        private static int firstOf(int otherwise, int... indexes) {
            int first = otherwise;
            for (int index : indexes) {
                if (index > 0) {
                    first = Math.min(first, index);
                }
            }
            return first;
        }

        int countJoins(boolean isLeftJoin) {
            int count = 0;
            for (int i = 0, n = joins.size(); i < n; i++) {
                count += joins.getQuick(i).isLeftJoin == isLeftJoin ? 1 : 0;
            }
            return count;
        }

        int countSingleKeyJoins() {
            int count = 0;
            for (int i = 0, n = joins.size(); i < n; i++) {
                count += SINGLE_KEY.matcher(joins.getQuick(i).key()).matches() ? 1 : 0;
            }
            return count;
        }

        boolean hasJoinPair(boolean isFirstLeft, boolean isSecondLeft) {
            for (int i = 1, n = joins.size(); i < n; i++) {
                if (joins.getQuick(i - 1).isLeftJoin == isFirstLeft && joins.getQuick(i).isLeftJoin == isSecondLeft) {
                    return true;
                }
            }
            return false;
        }

        boolean hasLaterJoin(java.util.function.Predicate<Join> predicate) {
            for (int i = 1, n = joins.size(); i < n; i++) {
                if (predicate.test(joins.getQuick(i))) {
                    return true;
                }
            }
            return false;
        }

        // A later join whose key reads the left input's column, or, with isOnLeftInput false, whose
        // key reads an earlier join's input.
        boolean hasLaterKey(String column, boolean isOnLeftInput) {
            return hasLaterJoin(j -> {
                final Set<String> aliases = aliases(j.key());
                if (!aliases.contains(j.alias) || aliases.size() != 2) {
                    return false;
                }
                if (!isOnLeftInput) {
                    return !aliases.contains("l");
                }
                return aliases.contains("l") && Pattern.compile("\\bl\\." + column + "(?:_v)?\\b").matcher(j.key()).find();
            });
        }

        // A WHERE conjunct over a later join's input and either the left input or, with "r", an
        // earlier join's input.
        boolean hasLaterPostFilter(String other) {
            for (int i = 0, n = conjuncts.size(); i < n; i++) {
                final Set<String> aliases = aliases(conjuncts.getQuick(i));
                if (aliases.size() != 2) {
                    continue;
                }
                boolean hasLater = false;
                boolean hasOther = false;
                for (String alias : aliases) {
                    hasLater |= alias.matches("r\\d+");
                    hasOther |= other.equals("l") ? alias.equals("l") : alias.startsWith("r");
                }
                if (hasLater && hasOther && (other.equals("l") || !aliases.contains("l"))) {
                    return true;
                }
            }
            return false;
        }

        // A later join of the given type whose residual reads exactly the given aliases.
        boolean hasLaterResidual(boolean isLeftJoin, Set<String> aliases) {
            return hasLaterJoin(j -> j.isLeftJoin == isLeftJoin && j.residual() != null && aliases(j.residual()).equals(aliases));
        }

        // A later LEFT join whose residual reads an earlier join's input and, with isLeftRead, the left
        // input, but not its own input: its master row alone.
        boolean hasLaterResidualOverMaster(boolean isLeftRead) {
            return hasLaterJoin(j -> {
                if (!j.isLeftJoin || j.residual() == null) {
                    return false;
                }
                final Set<String> aliases = aliases(j.residual());
                if (aliases.contains(j.alias) || aliases.contains(EquiJoinClause.LEFT_ALIAS) != isLeftRead) {
                    return false;
                }
                for (String alias : aliases) {
                    if (alias.startsWith(EquiJoinClause.RIGHT_ALIAS)) {
                        return true;
                    }
                }
                return false;
            });
        }

        // A later join of the given type whose residual reads its own input and either the left
        // input or, with "r", an earlier join's input.
        boolean hasLaterResidualOverOwnAnd(boolean isLeftJoin, String other) {
            return hasLaterJoin(j -> {
                if (j.isLeftJoin != isLeftJoin || j.residual() == null) {
                    return false;
                }
                final Set<String> aliases = aliases(j.residual());
                if (aliases.size() != 2 || !aliases.contains(j.alias)) {
                    return false;
                }
                for (String alias : aliases) {
                    if (!alias.equals(j.alias)) {
                        return other.equals("l") ? alias.equals("l") : alias.startsWith("r");
                    }
                }
                return false;
            });
        }

        boolean hasConjunct(String regex) {
            for (int i = 0, n = conjuncts.size(); i < n; i++) {
                if (conjuncts.getQuick(i).matches(regex)) {
                    return true;
                }
            }
            return false;
        }

        // True when an INNER join's residual, which becomes a WHERE conjunct, or a WHERE conjunct
        // reads the left input alone and is no interval over its timestamp, which the scan runs
        // instead of a filter.
        boolean hasLeftOnlyCondition() {
            for (int i = 0, n = joins.size(); i < n; i++) {
                final Join join = joins.getQuick(i);
                if (!join.isLeftJoin && join.residual() != null && aliases(join.residual()).equals(Set.of("l"))) {
                    return true;
                }
            }
            for (int i = 0, n = conjuncts.size(); i < n; i++) {
                final String conjunct = conjuncts.getQuick(i);
                if (!conjunct.startsWith("(l.ts >= '2024-01-") && aliases(conjunct).equals(Set.of("l"))) {
                    return true;
                }
            }
            return false;
        }

        // A WHERE conjunct that filters joined rows: one over two inputs, or one over a LEFT join's
        // input, which the join's misses reach.
        boolean hasPostFilter() {
            for (int i = 0, n = conjuncts.size(); i < n; i++) {
                final Set<String> aliases = aliases(conjuncts.getQuick(i));
                if (aliases.size() > 1) {
                    return true;
                }
                for (int j = 0, m = joins.size(); j < m; j++) {
                    final Join join = joins.getQuick(j);
                    if (join.isLeftJoin && aliases.contains(join.alias)) {
                        return true;
                    }
                }
            }
            return false;
        }

        // True when the last join with a residual is a LEFT join whose residual reads its own input
        // alone, and no WHERE conjunct filters joined rows.
        boolean hasLastResidualOverOwnInput() {
            for (int i = joins.size() - 1; i > -1; i--) {
                final Join join = joins.getQuick(i);
                final String residual = join.residual();
                if (residual != null) {
                    return join.isLeftJoin && aliases(residual).equals(Set.of(join.alias)) && !hasPostFilter();
                }
            }
            return false;
        }

        // True when the left input is a projection with a WHERE clause of its own.
        boolean isLeftProjectionFiltered() {
            return leftInput.startsWith("(") && indexAtDepthZero(leftInput.substring(1, leftInput.length() - 1), 0, " WHERE ") > 0;
        }

        // An INNER first join of two plain tables, with no condition over the left input alone or
        // the first join's input alone, which the optimiser would hand to that input's scan.
        boolean isSwapCandidateShape() {
            final Join first = joins.getQuick(0);
            if (first.isLeftJoin || !leftInput.matches("t\\d") || !first.input.matches("t\\d")) {
                return false;
            }
            for (int i = 0, n = joins.size(); i < n; i++) {
                final Join join = joins.getQuick(i);
                final String residual = join.residual();
                if (residual == null || join.isLeftJoin) {
                    continue;
                }
                final Set<String> aliases = aliases(residual);
                if (aliases.equals(Set.of("l")) || aliases.equals(Set.of("r"))) {
                    return false;
                }
            }
            for (int i = 0, n = conjuncts.size(); i < n; i++) {
                final Set<String> aliases = aliases(conjuncts.getQuick(i));
                if (aliases.equals(Set.of("l")) || aliases.equals(Set.of("r"))) {
                    return false;
                }
            }
            return true;
        }

        // The aliases of the window functions' columns.
        Set<String> windowAliases() {
            final Set<String> aliases = new HashSet<>();
            final Matcher matcher = Pattern.compile("\\) AS (c\\d+)").matcher(select);
            while (matcher.find()) {
                aliases.add(matcher.group(1));
            }
            return aliases;
        }

        // The window functions of the projection, or an empty string.
        String windows() {
            final StringBuilder windows = new StringBuilder();
            for (int at = select.indexOf(" OVER ("); at >= 0; at = select.indexOf(" OVER (", at + 1)) {
                final int start = select.lastIndexOf(", ", at) + 2;
                windows.append(select, start, EquiJoinClause.closing(select, at + " OVER ".length()) + 1).append(';');
            }
            return windows.toString();
        }
    }
}
