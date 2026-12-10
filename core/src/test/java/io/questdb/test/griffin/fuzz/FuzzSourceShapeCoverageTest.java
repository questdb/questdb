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
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.griffin.fuzz.types.IntType;
import io.questdb.test.griffin.fuzz.types.TimestampType;
import org.junit.Assert;
import org.junit.Test;

/**
 * Pins the SAMPLE BY inner queries of {@link FuzzSource}: they nest the stream GROUP BY under the outer clauses,
 * so the stream on/off axis reaches it under LATEST ON, windows, SAMPLE BY, GROUP BY and LIMIT.
 * <p>
 * Pins the ASOF and LT JOIN slave that computes its designated timestamp as well: the optimiser memoizes that
 * timestamp, so the memoization on/off axis reaches a join that reads it through both records of the slave cursor.
 * A fuzz run notices a slave that stopped memoizing its timestamp only when it draws enough such joins;
 * {@link #testTemporalJoinOverSlaveMemoizesItsTimestamp} compiles one on every run.
 */
public class FuzzSourceShapeCoverageTest extends AbstractCairoTest {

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

    @Test
    public void testTemporalJoinOverSlaveMemoizesItsTimestamp() throws Exception {
        allowFunctionMemoization();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (i INT, ts TIMESTAMP, j INT) TIMESTAMP(ts) PARTITION BY DAY");
            final ObjList<FuzzColumn> columns = new ObjList<>();
            columns.add(new FuzzColumn("i", IntType.INSTANCE));
            columns.add(new FuzzColumn("ts", TimestampType.INSTANCE));
            columns.add(new FuzzColumn("j", IntType.INSTANCE));
            final FuzzTable table = new FuzzTable("t", columns, "ts");
            final Rnd rnd = new Rnd();
            FuzzSource slave = null;
            for (int i = 0; i < 1_000; i++) {
                final FuzzSource candidate = FuzzSource.temporalJoinSlave(rnd, table);
                if (!candidate.isBareIdentifier()) {
                    slave = candidate;
                    break;
                }
            }
            Assert.assertNotNull("temporalJoinSlave() produced no projected slave in 1000 attempts", slave);

            // the two texts by which QueryRunner recognises the join and its memoized timestamp
            final String slaveSql = slave.getFromSql();
            Assert.assertTrue(slaveSql, slaveSql.startsWith(FuzzSource.MEMOIZED_TIMESTAMP_SLAVE_SQL));
            // the join selects no column of the slave: the slave memoizes its timestamp whatever the outer query reads
            for (String join : new String[]{"ASOF JOIN", "LT JOIN"}) {
                assertQuery("SELECT a.i FROM t a " + join + " " + slaveSql + " b")
                        .noLeakCheck()
                        .assertsPlanContaining(FuzzSource.MEMOIZED_TIMESTAMP_SLAVE_PLAN);
            }
        });
    }

    @Test
    public void testTemporalJoinSlavesComputeTheirTimestamp() {
        final ObjList<FuzzColumn> columns = new ObjList<>();
        columns.add(new FuzzColumn("i", IntType.INSTANCE));
        columns.add(new FuzzColumn("ts", TimestampType.INSTANCE));
        columns.add(new FuzzColumn("j", IntType.INSTANCE));
        final FuzzTable table = new FuzzTable("t", columns, "ts");
        final Rnd rnd = new Rnd();
        int projected = 0;
        for (int i = 0; i < 1_000; i++) {
            final FuzzSource source = FuzzSource.temporalJoinSlave(rnd, table);
            Assert.assertEquals("", source.getPrefixSql());
            Assert.assertTrue(source.isOrderStable());
            final String sql = source.getFromSql();
            if (source.isBareIdentifier()) {
                Assert.assertEquals("t", sql);
                Assert.assertSame(table, source.getTable());
                continue;
            }
            projected++;
            // hour(rts) and ORDER BY reference rts twice, and ORDER BY keeps rh from being pruned
            Assert.assertTrue(sql, sql.matches("\\(\\(SELECT dateadd\\('s', [0-2], ts\\) AS rts, hour\\(rts\\) AS rh, i, j FROM t ORDER BY rts, rh\\) TIMESTAMP\\(rts\\)\\)"));
            final FuzzTable slave = source.getTable();
            Assert.assertEquals("rts", slave.getTsColumnName());
            Assert.assertEquals(4, slave.getColumnCount());
            Assert.assertEquals("i", slave.getColumn(0).getName());
            Assert.assertEquals("rts", slave.getColumn(1).getName());
            Assert.assertSame(TimestampType.INSTANCE, slave.getColumn(1).getType());
            Assert.assertEquals("rh", slave.getColumn(2).getName());
            Assert.assertSame(IntType.INSTANCE, slave.getColumn(2).getType());
            Assert.assertEquals("j", slave.getColumn(3).getName());
        }
        Assert.assertTrue("only " + projected + " of 1000 slaves compute their timestamp", projected > 150);

        // a source without a designated timestamp has nothing to shift
        final FuzzTable noTimestamp = new FuzzTable("u", columns, null);
        for (int i = 0; i < 100; i++) {
            Assert.assertTrue(FuzzSource.temporalJoinSlave(rnd, noTimestamp).isBareIdentifier());
        }
    }
}
