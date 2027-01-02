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
import io.questdb.test.griffin.fuzz.clauses.WindowClause;
import io.questdb.test.griffin.fuzz.expr.BindContext;
import io.questdb.test.griffin.fuzz.types.DoubleType;
import io.questdb.test.griffin.fuzz.types.IntType;
import io.questdb.test.griffin.fuzz.types.LongType;
import io.questdb.test.griffin.fuzz.types.SymbolType;
import io.questdb.test.griffin.fuzz.types.TimestampType;
import io.questdb.test.griffin.fuzz.types.VarcharType;
import org.junit.Assert;
import org.junit.Test;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Pins the window shapes {@link WindowClause} has to keep producing for QueryFuzzTest: the streamed and the sorted
 * windows, the frames and options of the window kernels, and none of the frames where the existing engine returns
 * wrong rows, which the differential oracle would report against the batch engine's correct rows.
 * <p>
 * The generator is random, so each assertion runs over a corpus; the seed is fixed so a failure is reproducible.
 */
public class WindowShapeCoverageTest {
    private static final int CORPUS_SIZE = 3_000;
    private static final Pattern OVER = Pattern.compile("OVER \\(([^)]*)\\)");

    @Test
    public void testBindFormDrawsTheSameRandomSequence() {
        // QueryFuzzTest regenerates a query with a BindContext from the same rnd state and needs the same query shape
        // back, so building the bind form must not draw anything extra
        final FuzzSource source = source();
        final Rnd literalRnd = new Rnd(0x5eed, 0x3a11);
        final Rnd bindRnd = new Rnd(0x5eed, 0x3a11);
        for (int i = 0; i < CORPUS_SIZE; i++) {
            final GeneratedQuery literal = WindowClause.generate(literalRnd, source, null, false);
            WindowClause.generate(bindRnd, source, new BindContext(new Rnd(i, i), 50), false);
            Assert.assertEquals("query " + i + ": " + literal.sql(), literalRnd.getSeed0(), bindRnd.getSeed0());
            Assert.assertEquals("query " + i + ": " + literal.sql(), literalRnd.getSeed1(), bindRnd.getSeed1());
        }
    }

    @Test
    public void testCachedReferenceWrapsOnlyARescaledAverage() {
        final Rnd rnd = new Rnd(0x5eed, 0x77a1);
        final FuzzSource source = source();
        int references = 0;
        for (int i = 0; i < CORPUS_SIZE; i++) {
            final GeneratedQuery query = WindowClause.generate(rnd, source, null, false);
            final String reference = query.referenceSql();
            if (reference != null) {
                final String prefix = "CASE WHEN count() OVER () > 0 THEN ";
                Assert.assertTrue(reference, reference.contains(prefix + "avg("));
                Assert.assertEquals(query.sql(), reference.replace(prefix, "").replace(" END AS w", " AS w"));
                references++;
            }
        }
        Assert.assertTrue(references > 0 && references < CORPUS_SIZE);
    }

    @Test
    public void testCorpusCoversEveryShape() {
        final String corpus = corpus();
        assertCorpusMatches(corpus, "a window ordered by the timestamp alone", Pattern.compile("OVER \\((PARTITION BY [^)]* )?ORDER BY (t0\\.)?ts( ASC| DESC)?[) ]"));
        assertCorpusMatches(corpus, "a window sorted by another column first", Pattern.compile("ORDER BY (t0\\.)?c_\\w+( ASC| DESC)?, (t0\\.)?ts"));
        assertCorpusMatches(corpus, "a ranking window with ties", Pattern.compile("(rank|cume_dist)\\(\\) OVER \\((PARTITION BY [^)]* )?ORDER BY (t0\\.)?(c_\\w+|sym)( ASC| DESC)?\\)"));
        assertCorpusMatches(corpus, "IGNORE NULLS", Pattern.compile("(first_value|last_value|lag|lead)\\([^)]*\\) IGNORE NULLS OVER"));
        assertCorpusMatches(corpus, "lag() or lead() at offset 0", Pattern.compile("(lag|lead)\\([^)]*, 0[,)]"));
        assertCorpusMatches(corpus, "lag() or lead() of a SYMBOL", Pattern.compile("(lag|lead)\\((t0\\.)?sym[,)]"));
        assertCorpusMatches(corpus, "a frame that ends before the current row", Pattern.compile("ROWS BETWEEN \\d+ PRECEDING AND \\d+ PRECEDING"));
        assertCorpusMatches(corpus, "a frame that ends after the current row", Pattern.compile("ROWS BETWEEN \\d+ PRECEDING AND \\d+ FOLLOWING"));
        assertCorpusMatches(corpus, "a frame without rows", Pattern.compile("ROWS BETWEEN 1 PRECEDING AND 3 PRECEDING"));
        assertCorpusMatches(corpus, "EXCLUDE CURRENT ROW", Pattern.compile("EXCLUDE CURRENT ROW"));
        assertCorpusMatches(corpus, "a time range that ends before the current row", Pattern.compile("RANGE BETWEEN \\d+ (MINUTE|HOUR) PRECEDING AND \\d+ (MINUTE|HOUR) PRECEDING"));
        assertCorpusMatches(corpus, "a partitioned RANGE frame over the whole partition",
                Pattern.compile("PARTITION BY [^)]*RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING"));
        assertCorpusMatches(corpus, "a moment or a compensated sum over a sliding frame",
                Pattern.compile("(stddev|stddev_pop|variance|var_pop|ksum)\\(([^()]|\\([^()]*\\))*\\) OVER \\([^)]*ROWS BETWEEN \\d+ PRECEDING AND \\d+ (PRECEDING|FOLLOWING)\\)"));
        assertCorpusMatches(corpus, "a covariance or corr() over a time range",
                Pattern.compile("(covar_pop|covar_samp|corr)\\(([^()]|\\([^()]*\\))*\\) OVER \\([^)]*RANGE BETWEEN \\d+ (MINUTE|HOUR) PRECEDING"));
        assertCorpusMatches(corpus, "a moving average over a sorted window", Pattern.compile("avg\\(([^()]|\\([^()]*\\))*, '(alpha|period)', [0-9.]+\\) OVER \\([^)]*ORDER BY (t0\\.)?c_\\w+"));
        assertCorpusMatches(corpus, "a moving average that decays over time over a sorted window",
                Pattern.compile("avg\\(([^()]|\\([^()]*\\))*, '(second|minute)', \\d+\\) OVER \\([^)]*ORDER BY (t0\\.)?c_\\w+"));
        assertCorpusMatches(corpus, "a volume-weighted moving average",
                Pattern.compile("avg\\(([^()]|\\([^()]*\\))*, '(alpha|period|second|minute)', [0-9.]+, ([^()]|\\([^()]*\\))*\\) OVER"));
        assertCorpusMatches(corpus, "avg() of a DECIMAL into a scale of its own", Pattern.compile("avg\\(([^()]|\\([^()]*\\))*, [0-6]\\) OVER"));
        assertCorpusMatches(corpus, "uniform() or cadence()", Pattern.compile("(uniform|cadence)\\(\\d+(, \\d+)?\\) OVER \\(ORDER BY"));
        assertCorpusMatches(corpus, "count() of a VARCHAR", Pattern.compile("count\\((t0\\.)?c_vc\\) OVER"));
        assertCorpusMatches(corpus, "a keep flag of a series over the ascending timestamp",
                Pattern.compile("(m4|minmax|lttb|sdt)\\((t0\\.)?ts, ([^()]|\\([^()]*\\))*\\)( IGNORE NULLS)? OVER \\(ORDER BY (t0\\.)?ts( ASC)?\\)"));
    }

    @Test
    public void testCorpusHasNoShapeWithWrongLegacyRows() {
        // design Appendix A, W1 and W2: unpartitioned, a RANGE frame UNBOUNDED on both sides, and a frame from UNBOUNDED
        // PRECEDING that ends two rows or more back
        final Matcher over = OVER.matcher(corpus());
        int windows = 0;
        while (over.find()) {
            final String spec = over.group(1);
            windows++;
            if (!spec.startsWith("PARTITION BY")) {
                Assert.assertFalse(spec, spec.contains("RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING"));
                Assert.assertFalse(spec, Pattern.compile("UNBOUNDED PRECEDING AND ([2-9]|\\d{2,}) PRECEDING").matcher(spec).find());
            }
        }
        Assert.assertTrue(windows > CORPUS_SIZE);
    }

    private static void assertCorpusMatches(String corpus, String what, Pattern pattern) {
        Assert.assertTrue("the generator produced no query with " + what + " in " + CORPUS_SIZE + " queries", pattern.matcher(corpus).find());
    }

    private static String corpus() {
        final Rnd rnd = new Rnd(0x5eed, 0x77a1);
        final FuzzSource source = source();
        final StringBuilder corpus = new StringBuilder();
        for (int i = 0; i < CORPUS_SIZE; i++) {
            corpus.append(WindowClause.generate(rnd, source, null, false).sql()).append('\n');
        }
        return corpus.toString();
    }

    private static FuzzSource source() {
        final ObjList<FuzzColumn> columns = new ObjList<>();
        columns.add(new FuzzColumn("sym", SymbolType.INSTANCE));
        columns.add(new FuzzColumn("c_int", IntType.INSTANCE));
        columns.add(new FuzzColumn("c_long", LongType.INSTANCE));
        columns.add(new FuzzColumn("c_dbl", DoubleType.INSTANCE));
        columns.add(new FuzzColumn("c_vc", VarcharType.INSTANCE));
        columns.add(new FuzzColumn("ts", TimestampType.INSTANCE));
        return FuzzSource.direct(new FuzzTable("t", columns, "ts"));
    }
}
