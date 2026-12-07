/*******************************************************************************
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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

/**
 * Pins which decimal aggregation overflows {@link QueryRunner} tolerates when only some cursor
 * passes or differential sides reach them. A LIMIT over an async WINDOW JOIN stops reading, but
 * the workers reduce page frames past the cutoff eagerly, and a reduce error stops the frame
 * sequence, so whether a per-row aggregate overflow past the LIMIT surfaces depends on how far
 * the workers got. An overflow in a GROUP BY accumulator drains every frame and must surface
 * alike on every pass and side, so a difference there stays a failure. So does an overflow in a row
 * the LIMIT returns.
 */
public class WindowJoinLimitOverflowTest extends AbstractCairoTest {
    private static final String FRAME = " RANGE BETWEEN 1 hour PRECEDING AND CURRENT ROW";
    // 73 integer nines and 3 fractional ones: the DECIMAL(76, 3) maximum. The sum of two exceeds the
    // precision, which sum() reports when the cursor reads the row; the sum of six exceeds 256 bits,
    // which sum() reports while a worker reduces the row's frame.
    private static final String NEAR_MAX = "9".repeat(73) + ".999m";
    private static final String WINDOW_JOIN = "SELECT t.ts AS e0, sum(p.d) AS a0 FROM m_p t WINDOW JOIN s_p p ";

    @Test
    public void testLimitOverAsyncWindowJoinDetection() throws Exception {
        assertMemoryLeak(() -> {
            createTables("2024-01-01T01:00:00", "2023-12-31T23:59:00", "2023-12-31T23:59:30");
            // A LIMIT that streams, through projections and filters, to an async WINDOW JOIN:
            // the generic and the keyed (fast) operator, ordered by the master timestamp,
            // which needs no sort, or not ordered at all.
            assertLimitOverAsyncWindowJoin(WINDOW_JOIN + FRAME + " ORDER BY e0 LIMIT 2", "Async Window Join", true);
            assertLimitOverAsyncWindowJoin(WINDOW_JOIN + "ON (t.sym = p.sym)" + FRAME + " ORDER BY e0 LIMIT 2", "Async Window Fast Join", true);
            assertLimitOverAsyncWindowJoin(WINDOW_JOIN + FRAME + " WHERE t.sym = 'a' LIMIT 2", "Async Window Join", true);
            assertLimitOverAsyncWindowJoin("SELECT e0, a0 + 1 FROM (" + WINDOW_JOIN + FRAME + ") WHERE a0 > 0 LIMIT 2", "Async Window Join", true);
            // No LIMIT, or one that applies only after an operator has drained the join.
            assertLimitOverAsyncWindowJoin(WINDOW_JOIN + FRAME, "Async Window Join", false);
            assertLimitOverAsyncWindowJoin(WINDOW_JOIN + FRAME + " ORDER BY a0 LIMIT 2", "Async Window Join", false);
            assertLimitOverAsyncWindowJoin("SELECT sum(a0) FROM (" + WINDOW_JOIN + FRAME + ") LIMIT 1", "Async Window Join", false);
            // Aggregates that ride one accumulator.
            assertLimitOverAsyncWindowJoin("SELECT sym, sum(d) FROM s_p GROUP BY sym LIMIT 1", "Async Group By", false);
            assertLimitOverAsyncWindowJoin("SELECT ts, sum(d) OVER (ORDER BY ts) FROM s_p LIMIT 1", "Window", false);
            // The serial WINDOW JOIN computes a row's aggregates only when the LIMIT reads it.
            final boolean wasParallelWindowJoinEnabled = sqlExecutionContext.isParallelWindowJoinEnabled();
            sqlExecutionContext.setParallelWindowJoinEnabled(false);
            try {
                assertLimitOverAsyncWindowJoin(WINDOW_JOIN + FRAME + " ORDER BY e0 LIMIT 2", "Window Join", false);
            } finally {
                sqlExecutionContext.setParallelWindowJoinEnabled(wasParallelWindowJoinEnabled);
            }
        });
    }

    @Test
    public void testPerRowRuntimeError() {
        final CairoException overflow = CairoException.nonCritical().put("sum aggregation failed: Overflow in addition: result exceeds 256-bit capacity");
        Assert.assertTrue(QueryRunner.isPerRowRuntimeError(overflow, true));
        Assert.assertFalse(QueryRunner.isPerRowRuntimeError(overflow, false));
        Assert.assertFalse(QueryRunner.isPerRowRuntimeError(CairoException.nonCritical().put("could not open file"), true));
        // raised when the cursor reads the row, so the row is one the LIMIT returns
        final CairoException readOverflow = CairoException.nonCritical().put("sum aggregation failed: an overflow occurred");
        Assert.assertFalse(QueryRunner.isPerRowRuntimeError(readOverflow, true));
        final ImplicitCastException castError = ImplicitCastException.inconvertibleValue(1.5, ColumnType.DOUBLE, ColumnType.INT);
        Assert.assertTrue(QueryRunner.isPerRowRuntimeError(castError, true));
        Assert.assertTrue(QueryRunner.isPerRowRuntimeError(castError, false));
    }

    @Test
    public void testStorageOverflowInsideWindowJoinLimitFails() throws Exception {
        // six values in the window of the first master row only, which LIMIT 2 returns
        assertStorageDivergence("2024-01-01T01:00:00", sixSlaveTimestamps("2023-12-31T23:0"));
    }

    @Test
    public void testStorageOverflowPastWindowJoinLimitTolerated() throws Exception {
        assertMemoryLeak(() -> {
            // The three master rows share an HOUR partition, so one page frame. The six values, 00:31 to 00:36,
            // sit only in the window of the third row, past LIMIT 2, yet reducing the frame overflows its sum.
            createTables("2024-01-01T00:45:00", sixSlaveTimestamps("2024-01-01T00:3"));
            final QueryRunner.Result result = newStorageRunner().run(new GeneratedQuery(WINDOW_JOIN + FRAME + " ORDER BY e0 LIMIT 2", true));
            Assert.assertFalse(
                    "a WINDOW JOIN overflow past the LIMIT on one side only must be tolerated: "
                            + (result.getFailure() != null ? result.getFailure().getMessage() : ""),
                    result.isFailed()
            );
            Assert.assertEquals("window join limit overflow CairoException", result.getSkipReason());
        });
    }

    @Test
    public void testStorageOverflowUnderGroupByLimitFails() throws Exception {
        assertMemoryLeak(() -> {
            createTables("2024-01-01T01:00:00", "2023-12-31T23:59:00", "2023-12-31T23:59:30");
            final QueryRunner.Result result = newStorageRunner().run(new GeneratedQuery(
                    "SELECT sym, sum(d) AS a0 FROM s_p GROUP BY sym ORDER BY sym LIMIT 1", true));
            Assert.assertTrue("a GROUP BY overflow on one side only must fail", result.isFailed());
            Assert.assertTrue(result.getFailure().getMessage(), result.getFailure().getMessage().startsWith("storage divergence:"));
        });
    }

    @Test
    public void testStorageReadOverflowInsideWindowJoinLimitFails() throws Exception {
        // two values in the windows of both master rows LIMIT 2 returns; sum() reports them when the cursor reads
        assertStorageDivergence("2024-01-01T01:00:00", "2023-12-31T23:59:00", "2023-12-31T23:59:30");
    }

    private static void assertStorageDivergence(String thirdMasterTs, String... overflowTs) throws Exception {
        assertMemoryLeak(() -> {
            createTables(thirdMasterTs, overflowTs);
            final QueryRunner.Result result = newStorageRunner().run(new GeneratedQuery(WINDOW_JOIN + FRAME + " ORDER BY e0 LIMIT 2", true));
            Assert.assertTrue("a WINDOW JOIN overflow inside the LIMIT on one side only must fail", result.isFailed());
            Assert.assertTrue(result.getFailure().getMessage(), result.getFailure().getMessage().startsWith("storage divergence:"));
        });
    }

    // Master rows at 00:00, 00:30 and thirdMasterTs. The primary pair holds 1.000 at the slave timestamps, the
    // shadow pair NEAR_MAX, so the shadow overflows on every run and stands in for the side whose workers reduced
    // the overflowing row.
    private static void createTables(String thirdMasterTs, String... overflowTs) throws Exception {
        for (String side : new String[]{"p", "s"}) {
            execute("CREATE TABLE m_" + side + " (ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE s_" + side + " (ts TIMESTAMP, sym SYMBOL, d DECIMAL(76, 3)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("INSERT INTO m_" + side + " VALUES "
                    + "('2024-01-01T00:00:00', 'a'), ('2024-01-01T00:30:00', 'a'), ('" + thirdMasterTs + "', 'a')");
            final String d = side.equals("p") ? "1.000m" : NEAR_MAX;
            final StringBuilder values = new StringBuilder();
            for (String ts : overflowTs) {
                values.append(values.isEmpty() ? "" : ", ").append("('").append(ts).append("', 'a', ").append(d).append(')');
            }
            execute("INSERT INTO s_" + side + " VALUES " + values);
        }
    }

    private static QueryRunner newStorageRunner() {
        final ObjList<FuzzTable> tables = new ObjList<>();
        for (String name : new String[]{"m", "s"}) {
            final FuzzTable shadow = new FuzzTable(name + "_s", new ObjList<>(), "ts");
            tables.add(new FuzzTable(name + "_p", new ObjList<>(), "ts", FuzzTableFactory.ParquetMode.NONE, null, null, shadow));
        }
        return new QueryRunner(engine, sqlExecutionContext, false, true, false, false, null, true, tables, null);
    }

    // One timestamp a minute: minutePrefix ends with the tens digit of the minute, the helper adds 1 to 6.
    private static String[] sixSlaveTimestamps(String minutePrefix) {
        final String[] ts = new String[6];
        for (int i = 0; i < ts.length; i++) {
            ts[i] = minutePrefix + (i + 1) + ":00";
        }
        return ts;
    }

    private void assertLimitOverAsyncWindowJoin(String sql, String operator, boolean expected) throws Exception {
        assertQuery(sql).noLeakCheck().assertsPlanContaining(operator);
        try (RecordCursorFactory factory = engine.select(sql, sqlExecutionContext)) {
            Assert.assertEquals(sql, expected, QueryRunner.factoryHasLimitOverAsyncWindowJoin(factory));
        }
    }
}
