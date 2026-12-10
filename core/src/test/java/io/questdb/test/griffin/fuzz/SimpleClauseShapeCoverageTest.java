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
import io.questdb.test.griffin.fuzz.clauses.SimpleClause;
import io.questdb.test.griffin.fuzz.expr.BindContext;
import io.questdb.test.griffin.fuzz.types.DoubleType;
import io.questdb.test.griffin.fuzz.types.IntType;
import io.questdb.test.griffin.fuzz.types.SymbolType;
import io.questdb.test.griffin.fuzz.types.TimestampType;
import io.questdb.test.griffin.fuzz.types.VarcharType;
import org.junit.Assert;
import org.junit.Test;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Pins the query shapes {@link SimpleClause} has to keep producing for QueryFuzzTest: a negative
 * LIMIT, which a WHERE that evaluates differently on every read takes itself and answers from the
 * tail of the page frames, the always-true conjunct on rnd_double() that makes a WHERE such a
 * filter, and the reference without the conjunct that the runner compares the rows with.
 * QueryFuzzTest only proves the queries it happens to draw, so a generator that stops emitting
 * these would leave the tail read untested while the run stays green.
 * <p>
 * The generator is random, so each assertion runs over a corpus; the seeds are fixed so a failure
 * is reproducible.
 */
public class SimpleClauseShapeCoverageTest {
    private static final int CORPUS_SIZE = 2_000;
    // The LIMIT of the query itself ends it; the LIMIT of a sub-query in a predicate sits inside parentheses.
    private static final Pattern QUERY_LIMIT = Pattern.compile(" LIMIT -?\\d+$");

    @Test
    public void testBindFormDrawsTheSameRandomSequence() {
        // QueryFuzzTest regenerates a query with a BindContext from the same rnd state and needs
        // the same query shape back, so building the bind form must not draw anything extra.
        final FuzzSource source = orderStableSource();
        final Rnd literalRnd = new Rnd(0x5eed, 0x9505);
        final Rnd bindRnd = new Rnd(0x5eed, 0x9505);
        for (int i = 0; i < CORPUS_SIZE; i++) {
            final GeneratedQuery literal = SimpleClause.generate(literalRnd, source, null, false);
            final GeneratedQuery bind = SimpleClause.generate(bindRnd, source, new BindContext(new Rnd(i, i), 50), false);
            Assert.assertEquals("query " + i + ": " + literal.sql(), literalRnd.getSeed0(), bindRnd.getSeed0());
            Assert.assertEquals("query " + i + ": " + literal.sql(), literalRnd.getSeed1(), bindRnd.getSeed1());
            Assert.assertEquals(literal.sql(), hasUnstableConjunct(literal.sql()), hasUnstableConjunct(bind.sql()));
            Assert.assertEquals(literal.sql(), limit(literal.sql()), limit(bind.sql()));
            Assert.assertEquals(literal.sql(), literal.deterministic(), bind.deterministic());
        }
    }

    @Test
    public void testCorpusCoversEveryForm() {
        final Rnd rnd = new Rnd(0x5eed, 0xc0be);
        final FuzzSource source = orderStableSource();
        boolean hasNegativeLimit = false;
        boolean hasPositiveLimit = false;
        boolean hasConjunctAfterPredicate = false;
        boolean hasConjunctAlone = false;
        boolean hasConjunctUnderNegativeLimit = false;
        boolean hasDeterministicNegativeLimit = false;
        boolean hasTailComparedWithReference = false;
        for (int i = 0; i < CORPUS_SIZE; i++) {
            final GeneratedQuery query = SimpleClause.generate(rnd, source, null, false);
            final String sql = query.sql();
            final boolean isNegativeLimit = limit(sql).startsWith(" LIMIT -");
            hasNegativeLimit |= isNegativeLimit;
            hasPositiveLimit |= !limit(sql).isEmpty() && !isNegativeLimit;
            hasConjunctAfterPredicate |= sql.contains(" AND " + SimpleClause.UNSTABLE_CONJUNCT);
            hasConjunctAlone |= sql.contains(" WHERE " + SimpleClause.UNSTABLE_CONJUNCT);
            hasConjunctUnderNegativeLimit |= isNegativeLimit && hasUnstableConjunct(sql);
            hasDeterministicNegativeLimit |= isNegativeLimit && query.deterministic();
            hasTailComparedWithReference |= isNegativeLimit
                    && hasUnstableConjunct(sql)
                    && query.deterministic()
                    && query.referenceSql() != null;
        }
        Assert.assertTrue("a negative LIMIT", hasNegativeLimit);
        Assert.assertTrue("a positive LIMIT", hasPositiveLimit);
        Assert.assertTrue("the conjunct after a generated predicate", hasConjunctAfterPredicate);
        Assert.assertTrue("the conjunct as the whole WHERE", hasConjunctAlone);
        Assert.assertTrue("the conjunct under a negative LIMIT", hasConjunctUnderNegativeLimit);
        Assert.assertTrue("a negative LIMIT compared row for row", hasDeterministicNegativeLimit);
        // the runner compares the rows of the tail read, not only their count, with those of the reference
        Assert.assertTrue("the conjunct under a negative LIMIT compared row for row with its reference", hasTailComparedWithReference);
    }

    @Test
    public void testLimitDeterminism() {
        // Rows are compared one for one only where every run returns the same rows: a query without a LIMIT, or
        // LIMIT -N without an ORDER BY or a DISTINCT over a source that returns its rows in the same order every time.
        // Every other LIMIT can keep another subset of the rows on another run, so only its row count is compared.
        assertLimitDeterminism(orderStableSource(), true);
        assertLimitDeterminism(orderUnstableSource(), false);
    }

    @Test
    public void testReferenceDropsTheUnstableConjunct() {
        // The reference is the query with the conjunct cut out, so the two differ in nothing else.
        final Rnd rnd = new Rnd(0x5eed, 0xb4a2);
        final FuzzSource source = orderStableSource();
        for (int i = 0; i < CORPUS_SIZE; i++) {
            final GeneratedQuery query = SimpleClause.generate(rnd, source, null, false);
            final String sql = query.sql();
            if (!hasUnstableConjunct(sql)) {
                Assert.assertNull(sql, query.referenceSql());
                continue;
            }
            final String conjunct = sql.contains(" AND " + SimpleClause.UNSTABLE_CONJUNCT)
                    ? " AND " + SimpleClause.UNSTABLE_CONJUNCT
                    : " WHERE " + SimpleClause.UNSTABLE_CONJUNCT;
            final int at = sql.indexOf(conjunct);
            Assert.assertEquals(sql, sql.substring(0, at) + sql.substring(at + conjunct.length()), query.referenceSql());
        }
    }

    private static void assertLimitDeterminism(FuzzSource source, boolean isOrderStable) {
        Assert.assertEquals(isOrderStable, source.isOrderStable());
        final Rnd rnd = new Rnd(0x5eed, 0xd37e);
        for (int i = 0; i < CORPUS_SIZE; i++) {
            final GeneratedQuery query = SimpleClause.generate(rnd, source, null, false);
            final String sql = query.sql();
            final String body = sql.substring(source.getPrefixSql().length());
            final String limit = limit(sql);
            final boolean isDeterministic = limit.isEmpty()
                    || (limit.startsWith(" LIMIT -") && !hasQueryOrderBy(body) && !body.startsWith("SELECT DISTINCT ") && isOrderStable);
            Assert.assertEquals(sql, isDeterministic, query.deterministic());
        }
    }

    // Whether the query itself, outside the parentheses of its sub-queries and its string literals, has an ORDER BY.
    private static boolean hasQueryOrderBy(String sql) {
        int depth = 0;
        boolean isQuoted = false;
        for (int i = 0, n = sql.length(); i < n; i++) {
            final char c = sql.charAt(i);
            if (c == '\'') {
                isQuoted = !isQuoted;
            } else if (!isQuoted) {
                if (c == '(') {
                    depth++;
                } else if (c == ')') {
                    depth--;
                } else if (depth == 0 && sql.startsWith(" ORDER BY ", i)) {
                    return true;
                }
            }
        }
        return false;
    }

    private static boolean hasUnstableConjunct(String sql) {
        return sql.contains(SimpleClause.UNSTABLE_CONJUNCT);
    }

    private static String limit(String sql) {
        final Matcher matcher = QUERY_LIMIT.matcher(sql);
        return matcher.find() ? matcher.group() : "";
    }

    private static FuzzSource orderStableSource() {
        final ObjList<FuzzColumn> columns = new ObjList<>();
        columns.add(new FuzzColumn("sym", SymbolType.INSTANCE));
        columns.add(new FuzzColumn("c_int", IntType.INSTANCE));
        columns.add(new FuzzColumn("c_vc", VarcharType.INSTANCE));
        columns.add(new FuzzColumn("c_dbl", DoubleType.INSTANCE));
        columns.add(new FuzzColumn("ts", TimestampType.INSTANCE));
        return FuzzSource.direct(new FuzzTable("t", columns, "ts"));
    }

    // A sub-query over an aggregate, whose rows come in the order of a hash map.
    private static FuzzSource orderUnstableSource() {
        final Rnd rnd = new Rnd(0x5eed, 0xa66e);
        for (int i = 0; i < 1_000; i++) {
            final FuzzSource source = FuzzSource.subquery(rnd, orderStableSource());
            if (!source.isOrderStable()) {
                return source;
            }
        }
        throw new AssertionError("no aggregated sub-query in 1_000 draws");
    }
}
