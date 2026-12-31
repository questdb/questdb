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
import io.questdb.test.griffin.fuzz.clauses.SampleByClause;
import io.questdb.test.griffin.fuzz.types.BooleanType;
import io.questdb.test.griffin.fuzz.types.DecimalType;
import io.questdb.test.griffin.fuzz.types.DoubleArrayType;
import io.questdb.test.griffin.fuzz.types.DoubleType;
import io.questdb.test.griffin.fuzz.types.FloatType;
import io.questdb.test.griffin.fuzz.types.IPv4Type;
import io.questdb.test.griffin.fuzz.types.IntType;
import io.questdb.test.griffin.fuzz.types.Long256Type;
import io.questdb.test.griffin.fuzz.types.LongType;
import io.questdb.test.griffin.fuzz.types.ShortType;
import io.questdb.test.griffin.fuzz.types.StringType;
import io.questdb.test.griffin.fuzz.types.SymbolType;
import io.questdb.test.griffin.fuzz.types.TimestampType;
import io.questdb.test.griffin.fuzz.types.UuidType;
import io.questdb.test.griffin.fuzz.types.VarcharType;
import org.junit.Assert;
import org.junit.Test;

import java.util.regex.Pattern;

/**
 * Pins the aggregate shapes the GROUP BY clause generates: every family the batch engine evaluates through its
 * aggregate kernels, over arguments of the types those kernels read and of narrower types the overloads convert. The
 * generator is random, so each assertion runs over a corpus; the seed is fixed so a failure reproduces.
 */
public class AggregateShapeCoverageTest {
    private static final int CORPUS_SIZE = 6_000;

    @Test
    public void testMomentInputQueryKeepsProjectionKeysAndFilter() {
        final FuzzSource source = source();
        final Rnd rnd = new Rnd(0x5eed, 0xa66e);
        final Pattern call = Pattern.compile("covar_(?:pop|samp)\\(([^,]+), ([^)]+)\\) AS a0");
        final Pattern slope = Pattern.compile("SELECT (?:DISTINCT )?regr_slope\\(([^,]+), ([^)]+)\\) AS a0");
        final Pattern percentilePattern = Pattern.compile("SELECT (?:DISTINCT )?percentile_disc\\(");
        final Pattern skew = Pattern.compile("skewness(?:_pop|_samp)?\\(([^)]+)\\) AS a0");
        int filtered = 0;
        int bounded = 0;
        for (int i = 0; i < CORPUS_SIZE; i++) {
            final GeneratedQuery query = GroupByClause.generate(rnd, source, null, false);
            if (query.referenceSql() != null) {
                Assert.assertNull(query.momentInputs());
                continue;
            }
            final String sql = query.sql();
            final var pMatcher = percentilePattern.matcher(sql);
            if (pMatcher.find()) {
                final int start = pMatcher.end();
                final int end = sql.indexOf(") AS a0", start);
                final int comma = sql.lastIndexOf(", ", end);
                final String from = sql.substring(end + ") AS a0".length()).split(" GROUP BY | ORDER BY | LIMIT ", 2)[0];
                final String inputs = sql.substring(0, pMatcher.start()) + "SELECT "
                        + "cast(" + sql.substring(start, comma) + " as double) AS operand0, cast("
                        + sql.substring(comma + 2, end) + " as double) AS operand1" + from;
                Assert.assertEquals(sql, inputs, query.momentInputs().sql());
                Assert.assertEquals(GeneratedQuery.ScalarCheck.DISCRETE_PERCENTILE, query.momentInputs().scalarCheck());
                continue;
            }
            var matcher = call.matcher(sql);
            final boolean covariance = query.deterministic() && matcher.find();
            boolean scalarSlope = false;
            if (!covariance) {
                matcher = slope.matcher(sql);
                scalarSlope = matcher.find();
            }
            if (!covariance && !scalarSlope) {
                matcher = skew.matcher(sql);
                if (!matcher.find()) {
                    Assert.assertNull(query.momentInputs());
                    continue;
                }
                if (sql.contains(" LIMIT ")) {
                    bounded++;
                }
            }
            final String fromWhere = sql.substring(matcher.end()).split(" GROUP BY | ORDER BY | LIMIT ", 2)[0];
            final String prefix = scalarSlope
                    ? sql.substring(0, matcher.start()) + "SELECT "
                    : sql.substring(0, matcher.start()).replaceFirst("SELECT DISTINCT ", "SELECT ");
            final String expected = prefix + "cast(" + matcher.group(1)
                    + " as double) AS operand0" + (covariance || scalarSlope ? ", cast(" + matcher.group(2) + " as double) AS operand1" : "") + fromWhere;
            Assert.assertEquals(sql, expected, query.momentInputs().sql());
            Assert.assertEquals(covariance || scalarSlope ? 2 : 1, query.momentInputs().operandCount());
            Assert.assertEquals(scalarSlope ? GeneratedQuery.ScalarCheck.SLOPE : null, query.momentInputs().scalarCheck());
            if (covariance && fromWhere.contains(" WHERE ")) {
                filtered++;
            }
        }
        Assert.assertTrue("expected a filtered covariance", filtered > 0);
        Assert.assertTrue("expected skewness under a limit", bounded > 0);
    }

    @Test
    public void testCorpusCoversEveryKernelFamily() {
        final String corpus = corpus(source());
        for (String family : new String[]{"count", "sum", "avg", "min", "max", "ksum", "nsum", "geomean", "bit_and", "bit_or", "bit_xor",
                "first", "last", "first_not_null", "last_not_null", "arg_max", "arg_min", "bool_and", "bool_or"}) {
            assertCorpusMatches(corpus, family + "()", Pattern.compile("\\b" + family + "\\("));
        }
        assertCorpusMatches(corpus, "count()", Pattern.compile("count\\(\\) AS a0"));
        for (String type : new String[]{"BYTE", "SHORT", "INT", "LONG"}) {
            assertCorpusMatches(corpus, "a bitwise aggregate over " + type, Pattern.compile("bit_(?:and|or|xor)\\(\\(.*\\)::" + type + "\\) AS a0"));
        }
        for (String type : new String[]{"BYTE", "SHORT", "INT", "FLOAT"}) {
            assertCorpusMatches(corpus, "a converted argument of " + type, Pattern.compile("(?:sum|avg|min|max|count)\\(\\(.*\\)::" + type + "\\) AS a0"));
        }
        assertCorpusMatches(corpus, "a keyed aggregate", Pattern.compile("AS e0, (?:ksum|nsum|geomean|bit_and|bit_or|bit_xor)\\("));
        assertCorpusMatches(corpus, "a filtered aggregate", Pattern.compile("(?:ksum|nsum|geomean|bit_and|bit_or|bit_xor)\\(.* WHERE "));
        // arg_max() and arg_min() of a value that is a function of the key, of each value type
        for (String type : new String[]{"DOUBLE", "LONG", "VARCHAR"}) {
            assertCorpusMatches(corpus, "an arg_max() or arg_min() of a " + type + " value", Pattern.compile("arg_m(?:ax|in)\\(\\((.*)\\)::" + type + ", \\1\\) AS a0"));
        }
        assertCorpusMatches(corpus, "a keyed ordered aggregate", Pattern.compile("AS e0, (?:first_not_null|last_not_null|arg_max|arg_min|bool_and|bool_or)\\("));
        assertCorpusMatches(corpus, "a filtered ordered aggregate", Pattern.compile("(?:first_not_null|last_not_null|arg_max|arg_min|bool_and|bool_or)\\(.* WHERE "));
    }

    @Test
    public void testCorpusCoversTheStatisticalKernelFamilies() {
        final String corpus = corpus(source());
        for (String family : new String[]{"stddev", "stddev_pop", "stddev_samp", "variance", "var_pop", "var_samp", "skewness", "skewness_pop",
                "skewness_samp", "kurtosis", "kurtosis_pop", "kurtosis_samp"}) {
            assertCorpusMatches(corpus, family + "()", Pattern.compile("\\b" + family + "\\(.*\\) AS a0"));
        }
        for (String family : new String[]{"covar_pop", "covar_samp", "corr", "regr_slope", "regr_intercept", "regr_r2", "weighted_avg",
                "weighted_stddev", "weighted_stddev_rel", "weighted_stddev_freq", "vwap"}) {
            assertCorpusMatches(corpus, family + "() of two arguments", Pattern.compile("\\b" + family + "\\(.*, .*\\) AS a0"));
        }
        assertCorpusMatches(corpus, "haversine_dist_deg() of three arguments", Pattern.compile("haversine_dist_deg\\(.*, .*, .*\\) AS a0"));
        assertCorpusMatches(corpus, "a keyed statistical aggregate", Pattern.compile("AS e0, (?:stddev|var_pop|skewness|kurtosis|corr|covar_samp|regr_r2|vwap)\\("));
        assertCorpusMatches(corpus, "a filtered statistical aggregate", Pattern.compile("(?:stddev|kurtosis_samp|corr|weighted_avg|haversine_dist_deg)\\(.* WHERE "));
    }

    @Test
    public void testCorpusCoversTheWideKernelFamilies() {
        // the families of the kernels over DECIMAL, LONG256, UUID, SYMBOL, text and arrays: count() of each, sum() and
        // avg() of a DECIMAL, min() and max() of a DECIMAL, sum() of a LONG256, and first(), last() and their _not_null
        // forms of a text and of an array, keyed and filtered
        final ObjList<FuzzColumn> columns = new ObjList<>();
        columns.add(new FuzzColumn("sym", SymbolType.INSTANCE));
        columns.add(new FuzzColumn("c_int", IntType.INSTANCE));
        columns.add(new FuzzColumn("c_dec", new DecimalType(38, 4)));
        columns.add(new FuzzColumn("c_l256", Long256Type.INSTANCE));
        columns.add(new FuzzColumn("c_uuid", UuidType.INSTANCE));
        columns.add(new FuzzColumn("c_str", StringType.INSTANCE));
        columns.add(new FuzzColumn("c_vc", VarcharType.INSTANCE));
        columns.add(new FuzzColumn("c_arr", new DoubleArrayType(2)));
        columns.add(new FuzzColumn("ts", TimestampType.INSTANCE));
        final String corpus = corpus(FuzzSource.direct(new FuzzTable("t", columns, "ts")));
        for (String column : new String[]{"c_dec", "c_l256", "c_uuid", "sym", "c_str", "c_vc"}) {
            assertCorpusMatches(corpus, "count() of " + column, Pattern.compile("count\\((?:t0\\.)?" + column + "\\)"));
        }
        for (String family : new String[]{"sum", "avg", "min", "max"}) {
            assertCorpusMatches(corpus, family + "() of a DECIMAL", Pattern.compile(family + "\\((?:t0\\.)?c_dec\\)"));
        }
        assertCorpusMatches(corpus, "sum() of a LONG256", Pattern.compile("sum\\((?:t0\\.)?c_l256\\)"));
        assertCorpusMatches(corpus, "a keyed sum() of a DECIMAL", Pattern.compile("AS e0, .*(?:sum|avg)\\((?:t0\\.)?c_dec\\)"));
        assertCorpusMatches(corpus, "a filtered sum() of a DECIMAL", Pattern.compile("(?:sum|avg)\\((?:t0\\.)?c_dec\\).* WHERE "));
        for (String family : new String[]{"first", "last", "first_not_null", "last_not_null"}) {
            for (String column : new String[]{"c_str", "c_vc", "c_arr"}) {
                assertCorpusMatches(corpus, family + "() of " + column, Pattern.compile("\\b" + family + "\\((?:t0\\.)?" + column + "\\)"));
            }
        }
        assertCorpusMatches(corpus, "a keyed first() or last() of an array", Pattern.compile("AS e0, (?:first|last|first_not_null|last_not_null)\\((?:t0\\.)?c_arr\\)"));
    }

    @Test
    public void testSampleByCorpusCoversTheKernelFamilies() {
        // the aggregates a SAMPLE BY draws, which its kernels run bucket by bucket, under each FILL mode
        final Rnd rnd = new Rnd(0x5eed, 0x5a3b);
        final FuzzConfig config = new FuzzConfig(new Rnd(91, 17));
        final StringBuilder sampleBy = new StringBuilder();
        for (int i = 0; i < CORPUS_SIZE; i++) {
            sampleBy.append(SampleByClause.generate(rnd, source(), null, false, config).sql()).append('\n');
        }
        final String corpus = sampleBy.toString();
        for (String family : new String[]{"avg", "sum", "min", "max", "first", "last", "first_not_null", "last_not_null", "ksum", "count"}) {
            assertCorpusMatches(corpus, family + "() under a SAMPLE BY", Pattern.compile("\\b" + family + "\\((?!\\)).* SAMPLE BY "));
        }
        for (String fill : new String[]{"NULL", "PREV", "LINEAR", "0"}) {
            assertCorpusMatches(corpus, "a kernel family under FILL(" + fill + ")",
                    Pattern.compile("\\b(?:min|max|first|last|ksum)\\((?!\\)).* SAMPLE BY \\w+ FILL\\(" + fill + "\\)"));
        }
    }

    @Test
    public void testOnlyKeyedFilledSamplesWidenForLargerTables() {
        final Rnd left = new Rnd(1213, 775);
        final Rnd right = new Rnd(1213, 775);
        final FuzzConfig small = new FuzzConfig(new Rnd(91, 17));
        final FuzzConfig large = FuzzConfig.forConcurrency(new Rnd(91, 17));
        final FuzzSource source = source();
        final Pattern interval = Pattern.compile(" SAMPLE BY (5m|15m|1h|1d)");
        int widened = 0;
        int fineUnkeyed = 0;
        int fineUnfilled = 0;
        for (int i = 0; i < CORPUS_SIZE; i++) {
            final String a = SampleByClause.generate(left, source, null, false, small).sql();
            final String b = SampleByClause.generate(right, source, null, false, large).sql();
            if (b.contains(" AS k_a") && b.contains(" FILL(")) {
                final var bucket = interval.matcher(b);
                Assert.assertTrue(bucket.find());
                final long minutes = switch (bucket.group(1)) {
                    case "5m" -> 5;
                    case "15m" -> 15;
                    case "1h" -> 60;
                    default -> 1440;
                };
                final long span = (large.getRowsPerTable() - 1L) * large.getStepMicros();
                Assert.assertTrue((large.getRowsPerTable() + 3L) * (span / (minutes * 60_000_000L) + 2) <= 250_000L);
            }
            if (!a.equals(b)) {
                Assert.assertEquals(interval.matcher(a).replaceFirst(" SAMPLE BY ?"), interval.matcher(b).replaceFirst(" SAMPLE BY ?"));
                Assert.assertTrue(b.contains(" FILL("));
                Assert.assertFalse(b.contains(" SAMPLE BY 5m"));
                widened++;
            } else if (b.contains(" SAMPLE BY 5m")) {
                if (b.contains(" FILL(") && b.contains(" AS agg_a") && !b.contains(" AS k_a")) {
                    fineUnkeyed++;
                } else if (!b.contains(" FILL(") && b.contains(" AS k_a")) {
                    fineUnfilled++;
                }
            }
        }
        Assert.assertTrue(widened > 0);
        Assert.assertTrue(fineUnkeyed > 0);
        Assert.assertTrue(fineUnfilled > 0);
    }

    private static void assertCorpusMatches(String corpus, String what, Pattern pattern) {
        Assert.assertTrue("the generator produced no query with " + what + " in " + CORPUS_SIZE + " queries", pattern.matcher(corpus).find());
    }

    private static String corpus(FuzzSource source) {
        final Rnd rnd = new Rnd(0x5eed, 0xa66e);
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
        columns.add(new FuzzColumn("c_long", LongType.INSTANCE));
        columns.add(new FuzzColumn("c_short", ShortType.INSTANCE));
        columns.add(new FuzzColumn("c_dbl", DoubleType.INSTANCE));
        columns.add(new FuzzColumn("c_flt", FloatType.INSTANCE));
        columns.add(new FuzzColumn("c_bool", BooleanType.INSTANCE));
        columns.add(new FuzzColumn("c_ip", IPv4Type.INSTANCE));
        columns.add(new FuzzColumn("ts", TimestampType.INSTANCE));
        return FuzzSource.direct(new FuzzTable("t", columns, "ts"));
    }
}
