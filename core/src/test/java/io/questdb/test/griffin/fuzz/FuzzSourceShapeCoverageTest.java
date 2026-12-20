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
import io.questdb.test.griffin.fuzz.types.SymbolType;
import io.questdb.test.griffin.fuzz.types.TimestampType;
import io.questdb.test.griffin.fuzz.types.VarcharType;
import org.junit.Assert;
import org.junit.Test;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Pins the computed columns {@link FuzzSource} writes into the projection of a sub-query or CTE, so QueryFuzzTest keeps
 * drawing queries whose outer clause leaves a computed column unread, such as a bare count over the sub-query, and
 * queries that read one. Column pruning removes the unread ones; a generator that only renamed columns would leave
 * that path untested while the run stays green.
 * <p>
 * It also pins the SAMPLE BY inner queries of {@link FuzzSource}: they nest the stream GROUP BY under the outer clauses,
 * so the stream on/off axis reaches it under LATEST ON, windows, SAMPLE BY, GROUP BY and LIMIT.
 * <p>
 * The generator is random, so each assertion runs over a corpus; the seed is fixed so a failure is reproducible.
 */
public class FuzzSourceShapeCoverageTest {
    // each bind IN shape comes up about once in 10,000 queries of its kind: a corpus that holds about ten of each keeps
    // finding them when a change to the generator shifts its random draws
    private static final int BIND_IN_CORPUS_SIZE = 200_000;
    private static final Pattern COMPUTED_COLUMN = Pattern.compile("\\((\\w+) IS NULL\\) AS (r\\d+)");
    private static final int CORPUS_SIZE = 2_000;

    @Test
    public void testBindInListOverComputedColumnIsDrawn() {
        final Rnd rnd = new Rnd(0x5eed, 0xb1d);
        final FuzzSource base = base();
        final Pattern symbolAlias = Pattern.compile("\\bsym AS (r\\d+)");
        boolean hasSubquery = false;
        boolean hasCte = false;
        for (int i = 0; i < BIND_IN_CORPUS_SIZE && !(hasSubquery && hasCte); i++) {
            final boolean isCte = i % 2 == 1;
            final FuzzSource source = isCte ? FuzzSource.cte(rnd, base, i) : FuzzSource.subquery(rnd, base);
            final String sql = GroupByClause.generate(rnd, source, new BindContext(new Rnd(i, i), 50), false).sql();
            final Matcher alias = symbolAlias.matcher(sql);
            if (COMPUTED_COLUMN.matcher(sql).find() && alias.find() && Pattern.compile(
                    "\\b" + alias.group(1) + "\\)? (NOT )?IN \\([^)]*:" + BindContext.BIND_NAME_PREFIX + "\\d+"
            ).matcher(sql).find()) {
                hasSubquery |= !isCte;
                hasCte |= isCte;
            }
        }
        Assert.assertTrue("the generator produced no SYMBOL IN with a bind value over a sub-query computing a column in "
                + BIND_IN_CORPUS_SIZE + " queries", hasSubquery);
        Assert.assertTrue("the generator produced no SYMBOL IN with a bind value over a CTE computing a column in "
                + BIND_IN_CORPUS_SIZE + " queries", hasCte);
    }

    @Test
    public void testComputedColumnIsTypedBoolean() {
        // the outer clauses draw predicates, keys and aggregates by the column's type, which must be the result's
        final Rnd rnd = new Rnd(0x5eed, 0xc01d);
        final FuzzSource base = base();
        int computedCount = 0;
        int renamedCount = 0;
        for (int i = 0; i < CORPUS_SIZE; i++) {
            final FuzzSource source = i % 2 == 0 ? FuzzSource.subquery(rnd, base) : FuzzSource.cte(rnd, base, i);
            final String sql = source.getPrefixSql() + source.getFromSql();
            final FuzzTable table = source.getTable();
            for (int k = 0, n = table.getColumnCount(); k < n; k++) {
                final FuzzColumn column = table.getColumn(k);
                final Matcher matcher = Pattern.compile("\\((\\w+) IS NULL\\) AS " + column.getName() + "\\b").matcher(sql);
                if (matcher.find()) {
                    Assert.assertSame(sql, BooleanType.INSTANCE, column.getType());
                    Assert.assertNotEquals(sql, "ts", matcher.group(1));
                    Assert.assertNotEquals(sql, column.getName(), table.getTsColumnName());
                    computedCount++;
                } else if (column.getName().startsWith("r")) {
                    renamedCount++;
                }
            }
        }
        // one kept non-timestamp column in COMPUTED_COLUMN_ODDS is computed: the shares hold far from either bound
        Assert.assertTrue("computed " + computedCount, computedCount > 100);
        Assert.assertTrue("computed " + computedCount + ", renamed " + renamedCount, renamedCount > computedCount);
    }

    @Test
    public void testCountOverComputedColumnIsDrawn() {
        final Rnd rnd = new Rnd(0x5eed, 0xc0c0);
        final FuzzSource base = base();
        final Pattern countOverComputed = Pattern.compile("count\\(\\)[^\\n]* FROM \\(SELECT [^\\n]*\\(\\w+ IS NULL\\) AS r\\d+");
        boolean hasCountOverComputed = false;
        for (int i = 0; i < CORPUS_SIZE && !hasCountOverComputed; i++) {
            final String sql = GroupByClause.generate(rnd, FuzzSource.subquery(rnd, base), null, false).sql();
            hasCountOverComputed = countOverComputed.matcher(sql).find() && COMPUTED_COLUMN.matcher(sql).find();
        }
        Assert.assertTrue("the generator produced no count() over a sub-query computing a column in " + CORPUS_SIZE + " queries", hasCountOverComputed);
    }

    @Test
    public void testSmallFramesSplitDays() {
        final Rnd rnd = new Rnd();
        int smallFrames = 0;
        for (int i = 0; i < 1_000; i++) {
            final int maxRows = new FuzzConfig(rnd).getPageFrameMaxRows();
            if (maxRows > 0) {
                smallFrames++;
                // A full day holds 48 rows, so its bucket spans frames of at most 32.
                Assert.assertTrue(String.valueOf(maxRows), maxRows <= 32);
            }
        }
        Assert.assertTrue("only " + smallFrames + " of 1000 configs use small frames", smallFrames > 250);
    }

    @Test
    public void testSubqueriesSampleByKeepingTheTimestamp() {
        final ObjList<FuzzColumn> columns = new ObjList<>();
        columns.add(new FuzzColumn("ts", TimestampType.INSTANCE));
        columns.add(new FuzzColumn("i", IntType.INSTANCE));
        final FuzzSource base = FuzzSource.direct(new FuzzTable("t", columns, "ts"));
        final Rnd rnd = new Rnd();
        int keyed = 0;
        int keyedLimited = 0;
        int plain = 0;
        int plainLimited = 0;
        for (int i = 0; i < 1_000; i++) {
            final FuzzSource source = rnd.nextBoolean() ? FuzzSource.subquery(rnd, base) : FuzzSource.cte(rnd, base, i);
            final String sql = source.getPrefixSql() + source.getFromSql();
            if (sql.contains(" SAMPLE BY ")) {
                final FuzzTable table = source.getTable();
                Assert.assertTrue(source.isOrderStable());
                final boolean isLimited = sql.contains(" LIMIT -");
                if (sql.contains(" ORDER BY ts, k")) {
                    keyed++;
                    if (isLimited) {
                        keyedLimited++;
                    }
                    Assert.assertTrue(sql, sql.contains("SELECT ts AS ts, i AS k, count() AS cnt FROM t SAMPLE BY "));
                    Assert.assertNull(table.getTsColumnName());
                    Assert.assertEquals(3, table.getColumns().size());
                } else {
                    plain++;
                    if (isLimited) {
                        plainLimited++;
                    }
                    Assert.assertTrue(sql, sql.contains("SELECT ts AS ts, count() AS cnt FROM t SAMPLE BY "));
                    Assert.assertEquals("ts", table.getTsColumnName());
                    Assert.assertEquals(2, table.getColumns().size());
                }
            }
        }
        Assert.assertTrue("only " + keyed + " keyed and " + plain + " plain of 1000 sources sample by", keyed > 25 && plain > 25);
        // A negative LIMIT over the stream reads it through a lax copy.
        Assert.assertTrue("only " + keyedLimited + " keyed and " + plainLimited + " plain sources take a negative LIMIT",
                keyedLimited > 5 && plainLimited > 5);
    }

    private static FuzzSource base() {
        final ObjList<FuzzColumn> columns = new ObjList<>();
        columns.add(new FuzzColumn("sym", SymbolType.INSTANCE));
        columns.add(new FuzzColumn("c_int", IntType.INSTANCE));
        columns.add(new FuzzColumn("c_vc", VarcharType.INSTANCE));
        columns.add(new FuzzColumn("c_dbl", DoubleType.INSTANCE));
        columns.add(new FuzzColumn("ts", TimestampType.INSTANCE));
        return FuzzSource.direct(new FuzzTable("t", columns, "ts"));
    }
}
