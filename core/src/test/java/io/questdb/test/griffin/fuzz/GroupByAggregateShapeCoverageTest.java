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
import io.questdb.test.griffin.fuzz.clauses.GroupByClause;
import io.questdb.test.griffin.fuzz.expr.BindContext;
import io.questdb.test.griffin.fuzz.types.BooleanType;
import io.questdb.test.griffin.fuzz.types.DoubleType;
import io.questdb.test.griffin.fuzz.types.IntType;
import io.questdb.test.griffin.fuzz.types.StringType;
import io.questdb.test.griffin.fuzz.types.SymbolType;
import io.questdb.test.griffin.fuzz.types.TimestampType;
import io.questdb.test.griffin.fuzz.types.VarcharType;
import org.junit.Assert;
import org.junit.Test;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Pins the aggregate shapes {@link GroupByClause} has to keep producing for QueryFuzzTest.
 * QueryFuzzTest only proves the queries it happens to draw, so a generator that stops emitting
 * mode(), or its guarded argument that leaves groups with only NULL values, would leave the
 * parallel merge of those groups untested while the run stays green.
 * <p>
 * The generator is random, so each assertion runs over a corpus; the seed is fixed so a failure
 * is reproducible.
 */
public class GroupByAggregateShapeCoverageTest {
    private static final Pattern CONDITION_KEY = Pattern.compile("\\) WHERE (?:NOT )?e(\\d) (?:IS|AND|OR) ");
    private static final int CORPUS_SIZE = 2_000;
    private static final Pattern COUNT_TEST = Pattern.compile("count\\(\\) ([<>=]) (?=\\d+$)");
    private static final Pattern KEY_ALIAS = Pattern.compile(" AS e\\d+, ");

    @Test
    public void testBindFormDrawsTheSameRandomSequence() {
        // QueryFuzzTest regenerates a query with a BindContext from the same rnd state and needs
        // the same query shape back, so building the bind form must not draw anything extra.
        final FuzzSource source = source();
        final Rnd literalRnd = new Rnd(0x5eed, 0x60b1);
        final Rnd bindRnd = new Rnd(0x5eed, 0x60b1);
        for (int i = 0; i < CORPUS_SIZE; i++) {
            final GeneratedQuery literal = GroupByClause.generate(literalRnd, source, null, false);
            GroupByClause.generate(bindRnd, source, new BindContext(new Rnd(i, i), 50), false);
            Assert.assertEquals("query " + i + ": " + literal.sql(), literalRnd.getSeed0(), bindRnd.getSeed0());
            Assert.assertEquals("query " + i + ": " + literal.sql(), literalRnd.getSeed1(), bindRnd.getSeed1());
        }
    }

    @Test
    public void testCorpusCoversHavingShapes() {
        final String corpus = corpus();
        assertCorpusMatches(corpus, "an aggregate only HAVING reads", Pattern.compile("HAVING count\\(\\) > \\d"));
        assertCorpusMatches(corpus, "an upper bound on the group size", Pattern.compile("HAVING count\\(\\) < \\d"));
        assertCorpusMatches(corpus, "an exact group size", Pattern.compile("HAVING count\\(\\) = \\d"));
        assertCorpusMatches(corpus, "a group size larger than most", Pattern.compile("count\\(\\) [<>=] 25"));
        assertCorpusMatches(corpus, "the aggregate by alias", Pattern.compile("HAVING a0 IS (NOT )?NULL"));
        assertCorpusMatches(corpus, "the aggregate re-emitted", Pattern.compile("HAVING (count|sum|avg|min|max|first|last|count_distinct|approx_count_distinct)\\([^\\n]*\\) IS (NOT )?NULL"));
        assertCorpusMatches(corpus, "mode() by alias", Pattern.compile("HAVING (NOT )?\\(a0\\)"));
        assertCorpusMatches(corpus, "mode() re-emitted", Pattern.compile("HAVING (NOT )?\\(mode\\("));
        assertCorpusMatches(corpus, "a key and an aggregate under AND", Pattern.compile("HAVING e\\d IS (NOT )?NULL AND count\\(\\) [<>=] "));
        assertCorpusMatches(corpus, "a key and an aggregate under OR", Pattern.compile("HAVING e\\d IS (NOT )?NULL OR count\\(\\) [<>=] "));
        assertCorpusMatches(corpus, "a key re-emitted", Pattern.compile("HAVING \\([^\\n]*\\) IS (NOT )?NULL (AND|OR) count\\(\\) [<>=] "));
        assertCorpusMatches(corpus, "a boolean key as the condition", Pattern.compile("HAVING e\\d (AND|OR) count\\(\\) [<>=] "));
        assertCorpusMatches(corpus, "a boolean key under NOT", Pattern.compile("HAVING NOT e\\d (AND|OR) count\\(\\) [<>=] "));
        assertCorpusMatches(corpus, "a boolean key re-emitted under NOT", Pattern.compile("HAVING NOT \\([^\\n]*\\) (AND|OR) count\\(\\) [<>=] "));
        assertCorpusMatches(corpus, "a comparison key as the condition", Pattern.compile("HAVING \\(\\([^\\n]* (=|<>) [^\\n]*\\)\\) (AND|OR) count\\(\\) [<>=] "));
        assertCorpusMatches(corpus, "a comparison key under NOT", Pattern.compile("HAVING NOT \\(\\([^\\n]* (=|<>) [^\\n]*\\)\\) (AND|OR) count\\(\\) [<>=] "));
        assertCorpusMatches(corpus, "HAVING without GROUP BY", Pattern.compile("^(?![^\\n]* GROUP BY )[^\\n]* HAVING ", Pattern.MULTILINE));
        assertCorpusMatches(corpus, "HAVING after GROUP BY", Pattern.compile("GROUP BY [^\\n]* HAVING "));
    }

    @Test
    public void testCorpusCoversModeShapes() {
        final String corpus = corpus();
        assertCorpusMatches(corpus, "mode() over a plain argument", Pattern.compile("mode\\((?!CASE WHEN )[^\\n]*\\) IS NULL AS a0"));
        assertCorpusMatches(corpus, "a keyed mode()", Pattern.compile("AS e0, mode\\("));
        assertCorpusMatches(corpus, "a non-keyed mode()", Pattern.compile("SELECT mode\\("));
    }

    @Test
    public void testCorpusGuardsModeArguments() {
        // A guarded argument spells CASE WHEN <guard> THEN <arg> END, and the generator's own
        // searched CASE can spell the same text, so a single match does not show that the guard is
        // drawn. The guard wraps half of the mode() arguments, while the generator spells a searched
        // CASE for only a few percent of them, so without the guard far fewer than a quarter of the
        // arguments start with CASE WHEN.
        int modeCount = 0;
        int caseWhenCount = 0;
        for (String query : corpus().split("\n")) {
            if (query.contains("mode(")) {
                modeCount++;
                if (query.contains("mode(CASE WHEN ")) {
                    caseWhenCount++;
                }
            }
        }
        Assert.assertTrue(
                "only " + caseWhenCount + " of " + modeCount + " mode() arguments start with CASE WHEN, where the guard wraps about half",
                caseWhenCount * 4 > modeCount
        );
    }

    @Test
    public void testHavingReferenceFiltersTheDerivedGrouping() {
        // The reference must be the query's own grouping read as a derived table, with the HAVING
        // condition moved to an outer WHERE over its columns: anything else compares the query
        // with a different one.
        final Rnd rnd = new Rnd(0x5eed, 0x60b3);
        final FuzzSource source = source();
        int havingCount = 0;
        for (int i = 0; i < CORPUS_SIZE; i++) {
            final GeneratedQuery query = GroupByClause.generate(rnd, source, null, false);
            final String sql = query.sql();
            final int having = sql.indexOf(" HAVING ");
            final String reference = query.referenceSql();
            if (having < 0) {
                Assert.assertNull(sql, reference);
                continue;
            }
            havingCount++;
            Assert.assertNotNull(sql, reference);
            final int selectList = sql.indexOf("SELECT ") + "SELECT ".length();
            final int aggregateHi = sql.indexOf(" AS a0");
            final Matcher keyAlias = KEY_ALIAS.matcher(sql.substring(0, aggregateHi));
            final Matcher conditionKey = CONDITION_KEY.matcher(reference);
            final int key = conditionKey.find() ? Integer.parseInt(conditionKey.group(1)) : -1;
            String keySql = null;
            int aggregateLo = selectList;
            int keyCount = 0;
            while (keyAlias.find()) {
                if (keyCount == key) {
                    keySql = sql.substring(aggregateLo, keyAlias.start());
                }
                aggregateLo = keyAlias.end();
                keyCount++;
            }
            final int tail = tailOf(sql, having);
            String condition = sql.substring(having + " HAVING ".length(), tail);
            if (keySql != null) {
                condition = condition.replace('(' + keySql + ')', "e" + key);
            }
            final boolean isCount = COUNT_TEST.matcher(condition).find();
            final StringBuilder expected = new StringBuilder("SELECT ");
            for (int k = 0; k < keyCount; k++) {
                expected.append('e').append(k).append(", ");
            }
            expected.append("a0 FROM (SELECT ").append(sql, selectList, aggregateHi + " AS a0".length())
                    .append(isCount ? ", count() AS h0" : "")
                    .append(sql, aggregateHi + " AS a0".length(), having)
                    .append(") WHERE ")
                    .append(isCount ? COUNT_TEST.matcher(condition).replaceFirst("h0 $1 ") : condition.replace(sql.substring(aggregateLo, aggregateHi), "a0"))
                    .append(sql, tail, sql.length());
            Assert.assertEquals(sql, expected.toString(), reference);
        }
        Assert.assertTrue("only " + havingCount + " of " + CORPUS_SIZE + " queries have HAVING, where about a third do", havingCount * 4 > CORPUS_SIZE);
    }

    private static void assertCorpusMatches(String corpus, String what, Pattern pattern) {
        Assert.assertTrue(
                "the generator produced no query with " + what + " in " + CORPUS_SIZE + " queries",
                pattern.matcher(corpus).find()
        );
    }

    private static String corpus() {
        final Rnd rnd = new Rnd(0x5eed, 0x60b2);
        final FuzzSource source = source();
        final StringBuilder corpus = new StringBuilder();
        for (int i = 0; i < CORPUS_SIZE; i++) {
            corpus.append(GroupByClause.generate(rnd, source, null, false).sql()).append('\n');
        }
        return corpus.toString();
    }

    private static FuzzSource source() {
        final ObjList<FuzzColumn> columns = new ObjList<>();
        columns.add(new FuzzColumn("c_bool", BooleanType.INSTANCE));
        columns.add(new FuzzColumn("sym", SymbolType.INSTANCE));
        columns.add(new FuzzColumn("c_int", IntType.INSTANCE));
        columns.add(new FuzzColumn("c_vc", VarcharType.INSTANCE));
        columns.add(new FuzzColumn("c_str", StringType.INSTANCE));
        columns.add(new FuzzColumn("c_dbl", DoubleType.INSTANCE));
        columns.add(new FuzzColumn("ts", TimestampType.INSTANCE));
        return FuzzSource.direct(new FuzzTable("t", columns, "ts"));
    }

    private static int tailOf(String sql, int having) {
        final int orderBy = sql.indexOf(" ORDER BY ", having);
        if (orderBy >= 0) {
            return orderBy;
        }
        final int limit = sql.indexOf(" LIMIT ", having);
        return limit >= 0 ? limit : sql.length();
    }
}
