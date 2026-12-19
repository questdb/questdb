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
import io.questdb.test.griffin.fuzz.types.DoubleType;
import io.questdb.test.griffin.fuzz.types.IntType;
import io.questdb.test.griffin.fuzz.types.StringType;
import io.questdb.test.griffin.fuzz.types.SymbolType;
import io.questdb.test.griffin.fuzz.types.TimestampType;
import io.questdb.test.griffin.fuzz.types.VarcharType;
import org.junit.Assert;
import org.junit.Test;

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
    private static final int CORPUS_SIZE = 2_000;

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
        columns.add(new FuzzColumn("sym", SymbolType.INSTANCE));
        columns.add(new FuzzColumn("c_int", IntType.INSTANCE));
        columns.add(new FuzzColumn("c_vc", VarcharType.INSTANCE));
        columns.add(new FuzzColumn("c_str", StringType.INSTANCE));
        columns.add(new FuzzColumn("c_dbl", DoubleType.INSTANCE));
        columns.add(new FuzzColumn("ts", TimestampType.INSTANCE));
        return FuzzSource.direct(new FuzzTable("t", columns, "ts"));
    }
}
