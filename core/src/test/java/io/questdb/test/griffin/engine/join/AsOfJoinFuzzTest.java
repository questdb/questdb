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

package io.questdb.test.griffin.engine.join;

import io.questdb.PropertyKey;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.std.LongList;
import io.questdb.std.Numbers;
import io.questdb.std.Rnd;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.TestTimestampType;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.Collections;
import java.util.List;

public class AsOfJoinFuzzTest extends AbstractCairoTest {
    private static final boolean RUN_ALL_PERMUTATIONS = false;
    private static final int RUN_N_PERMUTATIONS = 100;
    private final TestTimestampType leftTableTimestampType;
    private final TestTimestampType rightTableTimestampType;

    public AsOfJoinFuzzTest() {
        Rnd rnd = TestUtils.generateRandom(LOG);
        this.leftTableTimestampType = TestUtils.getTimestampType(rnd);
        this.rightTableTimestampType = TestUtils.getTimestampType(rnd);
    }

    @Test
    public void testFuzzManyDuplicates() throws Exception {
        testFuzz(50);
    }

    @Test
    public void testFuzzNoDuplicates() throws Exception {
        testFuzz(0);
    }

    @Test
    public void testFuzzPartitionByNoneManyDuplicates() throws Exception {
        testFuzzPartitionByNone(50);
    }

    @Test
    public void testFuzzPartitionByNoneNoDuplicates() throws Exception {
        testFuzzPartitionByNone(0);
    }

    @Test
    public void testFuzzPartitionByNoneSomeDuplicates() throws Exception {
        testFuzzPartitionByNone(10);
    }

    @Test
    public void testFuzzSomeDuplicates() throws Exception {
        testFuzz(10);
    }

    private static String generateOnClause(JoinKeyType joinKeyType, ProjectionType projectionType) {
        boolean renamed = projectionType == ProjectionType.RENAME_COLUMN;
        return switch (joinKeyType) {
            case SINGLE_SYMBOL -> renamed ? " on t1.s = t2.s2 " : " on s ";
            case SYMBOL_AND_INT -> renamed
                    ? " on (t1.s = t2.s2) and (t1.val = t2.val2) "
                    : " on (t1.s = t2.s) and (t1.val = t2.val) ";
            case SYMBOL_AND_TIMESTAMP -> renamed
                    ? " on (t1.s = t2.s2) and (t1.ts = t2.ts2) "
                    : " on (t1.s = t2.s) and (t1.ts = t2.ts) ";
            case TIMESTAMP_COPY_SHARING_SLAVE_COLUMN -> renamed
                    ? " on (t1.tc = t2.tk2) and (t1.tk = t2.tk2) "
                    : " on (t1.tc = t2.tk) and (t1.tk = t2.tk) ";
            case TIMESTAMP_SHARING_SLAVE_COLUMN -> renamed
                    ? " on (t1.ts = t2.tk2) and (t1.tk = t2.tk2) "
                    : " on (t1.ts = t2.tk) and (t1.tk = t2.tk) ";
        };
    }

    private static boolean isDesignatedTimestampKey(JoinKeyType joinKeyType) {
        return joinKeyType == JoinKeyType.SYMBOL_AND_TIMESTAMP;
    }

    /**
     * Checks if a parameter combination is valid and should be tested.
     * Invalid combinations are filtered out before selecting the random subset.
     */
    private static boolean isValidPermutation(Object[] params) {
        JoinType joinType = (JoinType) params[0];
        ProjectionType projectionType = (ProjectionType) params[4];
        JoinKeyType joinKeyType = (JoinKeyType) params[8];

        // Multi-column join keys only make sense for keyed joins
        if (joinKeyType != JoinKeyType.SINGLE_SYMBOL &&
                (joinType == JoinType.ASOF_NONKEYED || joinType == JoinType.LT_NONKEYED)) {
            return false;
        }

        // assertDesignatedTimestampKeysRejected() covers the keys that the planner rejects
        if (isDesignatedTimestampKey(joinKeyType)) {
            return false;
        }

        // Keyed joins can't remove symbol column since it is used as a JOIN key
        if (projectionType == ProjectionType.REMOVE_SYMBOL_COLUMN &&
                (joinType == JoinType.ASOF || joinType == JoinType.LT) &&
                joinKeyType != JoinKeyType.TIMESTAMP_COPY_SHARING_SLAVE_COLUMN &&
                joinKeyType != JoinKeyType.TIMESTAMP_SHARING_SLAVE_COLUMN) {
            return false;
        }

        return true;
    }

    // The tk of a t1 row: its designated timestamp in microseconds, a microsecond later, or NULL.
    private static String masterTk(Rnd rnd, long tsMicros) {
        final int pick = rnd.nextInt(10);
        if (pick == 0) {
            return "null";
        }
        return String.valueOf(pick == 1 ? tsMicros + 1 : tsMicros);
    }

    // The tk of a t2 row: the designated timestamp of a random t1 row in microseconds, or NULL.
    private static String slaveTk(Rnd rnd, LongList masterMicros) {
        if (masterMicros.size() == 0 || rnd.nextInt(10) == 0) {
            return "null";
        }
        return String.valueOf(masterMicros.getQuick(rnd.nextInt(masterMicros.size())));
    }

    // An ASOF or LT join on several keys cannot use a designated timestamp as one of them.
    private void assertDesignatedTimestampKeysRejected() throws Exception {
        for (JoinKeyType joinKeyType : JoinKeyType.values()) {
            if (!isDesignatedTimestampKey(joinKeyType)) {
                continue;
            }
            for (ProjectionType projectionType : new ProjectionType[]{ProjectionType.NONE, ProjectionType.RENAME_COLUMN}) {
                final String slave = projectionType == ProjectionType.NONE ? "t2" : "(select s as s2, ts as ts2, i as i2, val as val2, tk as tk2 from t2) t2";
                for (String join : new String[]{"ASOF", "LT"}) {
                    final String query = "select * from t1 " + join + " JOIN " + slave + generateOnClause(joinKeyType, projectionType);
                    assertQuery(query)
                            .noLeakCheck()
                            .fails(query.indexOf(join), "ASOF/LT JOIN cannot use designated timestamp as a join key");
                }
            }
        }
    }

    private void assertResultSetsMatch0(Rnd rnd) {
        Object[][] allOpts = {
                JoinType.values(),
                NumIntervals.values(),
                LimitType.values(),
                {true, false}, // exercise filters
                ProjectionType.values(),
                {true, false}, // apply outer projection
                {-1L, 100_000L}, // max tolerance in seconds, -1 = no tolerance
                HintType.values(), // ASOF_*_SEARCH hint to apply
                JoinKeyType.values(), // single vs multi-column ON clause
        };

        final Object[][] allPermutations = TestUtils.cartesianProduct(allOpts);
        // Filter out invalid combinations before selecting the random subset
        List<Object[]> validPermutations = new java.util.ArrayList<>();
        for (Object[] params : allPermutations) {
            if (isValidPermutation(params)) {
                validPermutations.add(params);
            }
        }

        final Object[][] permutations;
        if (RUN_ALL_PERMUTATIONS) {
            permutations = validPermutations.toArray(new Object[0][]);
        } else {
            Collections.shuffle(validPermutations);
            int count = Math.min(RUN_N_PERMUTATIONS, validPermutations.size());
            permutations = validPermutations.subList(0, count).toArray(new Object[0][]);
        }

        for (int i = 0, n = permutations.length; i < n; i++) {
            Object[] params = permutations[i];
            JoinType joinType = (JoinType) params[0];
            NumIntervals numIntervals = (NumIntervals) params[1];
            LimitType limitType = (LimitType) params[2];
            boolean exerciseFilters = (boolean) params[3];
            ProjectionType projectionType = (ProjectionType) params[4];
            boolean applyOuterProjection = (boolean) params[5];
            long maxTolerance = (long) params[6];
            HintType hintType = (HintType) params[7];
            JoinKeyType joinKeyType = (JoinKeyType) params[8];

            String paramsMsg = "joinType=" + joinType +
                    ", numIntervals=" + numIntervals +
                    ", limitType=" + limitType +
                    ", exerciseFilters=" + exerciseFilters +
                    ", projectionType=" + projectionType +
                    ", applyOuterProjection=" + applyOuterProjection +
                    ", maxTolerance=" + maxTolerance +
                    ", hintType=" + hintType +
                    ", joinKeyType=" + joinKeyType;
            LOG.info().$("Testing with parameters: ").$(paramsMsg).$();
            try {
                assertResultSetsMatch0(joinType, numIntervals, limitType, exerciseFilters, projectionType,
                        applyOuterProjection, maxTolerance, hintType, joinKeyType, rnd);
            } catch (Throwable e) {
                throw new AssertionError("Failed with parameters: " + paramsMsg, e);
            }
        }
    }

    private void assertResultSetsMatch0(
            JoinType joinType,
            NumIntervals numIntervalsOpt,
            LimitType limitType,
            boolean exerciseFilters,
            ProjectionType projectionType,
            boolean applyOuterProjection,
            long maxTolerance,
            HintType hintType,
            JoinKeyType joinKeyType,
            Rnd rnd
    ) throws Exception {
        String join;
        String onSuffix = "";
        switch (joinType) {
            case ASOF -> {
                join = " ASOF";
                onSuffix = generateOnClause(joinKeyType, projectionType);
            }
            case ASOF_NONKEYED -> join = " ASOF";
            case LT_NONKEYED -> join = " LT";
            case LT -> {
                join = " LT";
                onSuffix = generateOnClause(joinKeyType, projectionType);
            }
            default -> throw new IllegalArgumentException("Unexpected join type: " + joinType);
        }

        final long toleranceSeconds;
        if (maxTolerance != -1) {
            toleranceSeconds = rnd.nextLong(maxTolerance) + 1;
            onSuffix += " tolerance " + toleranceSeconds + "s ";
        } else {
            toleranceSeconds = 0;
        }

        StringSink filter = new StringSink();
        if (numIntervalsOpt != NumIntervals.ZERO) {
            final int numIntervals = (numIntervalsOpt == NumIntervals.ONE) ? 1 : rnd.nextInt(4) + 2;
            long baseTs = MicrosFormatUtils.parseTimestamp("2000-01-01T00:00:00.000Z");
            for (int i = 0; i < numIntervals; i++) {
                if (i == 0) {
                    filter.put(" where ts between '");
                } else {
                    filter.put(" or ts between '");
                }
                int startDays = rnd.nextInt(10 * (i + 1));
                int endDays = startDays + rnd.nextInt(100) + 1;
                long tsStart = baseTs + Micros.DAY_MICROS * startDays;
                long tsEnd = baseTs + Micros.DAY_MICROS * endDays;
                MicrosFormatUtils.appendDateTimeUSec(filter, tsStart);
                filter.put("' and '");
                MicrosFormatUtils.appendDateTimeUSec(filter, tsEnd);
                filter.put("'");
            }
        }
        if (exerciseFilters) {
            int n = rnd.nextInt(5) + 1;
            for (int i = 0; i < n; i++) {
                if (i == 0 && numIntervalsOpt == NumIntervals.ZERO) {
                    filter.put("where i != ");
                } else {
                    filter.put(" and i != ");
                }
                int toBeExcluded = rnd.nextInt(100);
                filter.put(toBeExcluded);
            }
            // let's exercise symbol columns too,
            // symbols and symbol sources can be tricky
            filter.put(" and s = 's_0' ");
        }

        String projection;
        // (ts TIMESTAMP, i INT, s SYMBOL, val INT, tk TIMESTAMP)
        String slaveTimestampColumnName = "ts1";
        switch (projectionType) {
            case NONE:
                projection = "*";
                break;
            case CROSS_COLUMN:
                projection = "s, ts, i, val, tk";
                break;
            case RENAME_COLUMN:
                projection = "s as s2, ts as ts2, i as i2, val as val2, tk as tk2";
                slaveTimestampColumnName = "ts2";
                break;
            case ADD_COLUMN:
                projection = "*, i as i2";
                break;
            case REMOVE_SYMBOL_COLUMN:
                projection = "ts, i, val, tk";
                break;
            case REMOVE_TIMESTAMP_COLUMN:
                projection = "i, s, val, tk";
                slaveTimestampColumnName = null;
                break;
            default:
                throw new IllegalArgumentException("Unexpected projection type: " + projectionType);
        }

        String outerProjection = "*";
        if (applyOuterProjection) {
            char mainProjectionSuffix = projectionType == ProjectionType.RENAME_COLUMN ? '2' : ' ';
            outerProjection = "t1.ts, t2.i" + mainProjectionSuffix;
            slaveTimestampColumnName = null;
        }

        String hint = switch (hintType) {
            case MEMOIZED -> " /*+ asof_memoized(t1 t2) */ ";
            case MEMOIZED_DRIVEBY -> " /*+ asof_memoized_driveby(t1 t2) */ ";
            case INDEX -> " /*+ asof_index(t1 t2) */ ";
            case DENSE -> " /*+ asof_dense(t1 t2) */ ";
            case LINEAR -> " /*+ asof_linear(t1 t2) */ ";
            default -> "";
        };
        String query = "select " + hint + outerProjection + " from " + "t1" + join + " JOIN " + "(select " + projection + " from t2 " + filter + ") t2" + onSuffix;
        int limit = -1;
        switch (limitType) {
            case POSITIVE_LIMIT:
                limit = rnd.nextInt(100);
                query = "select * from (" + query + " ) limit " + limit;
                break;
            case NEGATIVE_LIMIT:
                limit = rnd.nextInt(100) + 1;
                query = "select * from (" + query + ") limit -" + limit;
                break;
            case NO_LIMIT:
                break;
        }

        final StringSink expectedSink = new StringSink();
        sink.clear();
        printSql(query, true);
        expectedSink.put(sink);

        sink.clear();
        printSql("EXPLAIN " + query, false);
        if (isBatchEngine()) {
            // BATCH uses unified Asof/Lt Join Frame Lookup (or Ordered Build / Sweep) and ignores legacy asof_* hints.
            if (limitType != LimitType.POSITIVE_LIMIT || limit > 0) {
                final String expectedJoin = (joinType == JoinType.ASOF || joinType == JoinType.ASOF_NONKEYED)
                        ? "Asof Join "
                        : "Lt Join ";
                TestUtils.assertContains(sink, expectedJoin);
            }
        } else if (hintType == HintType.LINEAR) {
            TestUtils.assertNotContains(sink, "AsOf Join Indexed");
            TestUtils.assertNotContains(sink, "AsOf Join Memoized");
            TestUtils.assertNotContains(sink, "AsOf Join Dense");
            TestUtils.assertNotContains(sink, "AsOf Join Fast");
            TestUtils.assertNotContains(sink, "Lt Join Fast");
        } else if (joinType == JoinType.ASOF_NONKEYED && numIntervalsOpt == NumIntervals.MANY) {
            TestUtils.assertContains(sink, "AsOf Join Fast");
        } else if (joinType == JoinType.ASOF && numIntervalsOpt != NumIntervals.MANY && !exerciseFilters
                && joinKeyType == JoinKeyType.SINGLE_SYMBOL) {
            // Single-symbol optimizations (INDEX, MEMOIZED, DENSE) only apply to single-column joins
            String algo = switch (hintType) {
                case INDEX -> "Indexed";
                case MEMOIZED, MEMOIZED_DRIVEBY -> "Memoized";
                case DENSE -> "Dense Single Symbol";
                default -> "Fast";
            };
            TestUtils.assertContains(sink, "AsOf Join " + algo);
        }

        final StringSink actualSink = new StringSink();
        sink.clear();
        printSql(query, false);
        actualSink.put(sink);
        TestUtils.assertEquals(expectedSink, actualSink);

        if (slaveTimestampColumnName != null) {
            try (RecordCursorFactory factory = select(query);
                 RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                Record record = cursor.getRecord();
                RecordMetadata metadata = factory.getMetadata();
                int masterColIndex = metadata.getColumnIndex("ts");
                int slaveColIndex = metadata.getColumnIndex(slaveTimestampColumnName);
                TimestampDriver masterTimestampDriver = ColumnType.getTimestampDriver(metadata.getColumnType(masterColIndex));
                TimestampDriver slaveTimestampDriver = ColumnType.getTimestampDriver(metadata.getColumnType(slaveColIndex));

                while (cursor.hasNext()) {
                    long masterTimestamp = masterTimestampDriver.toMicros(record.getTimestamp(masterColIndex));
                    long slaveTimestamp = slaveTimestampDriver.toMicros(record.getTimestamp(slaveColIndex));
                    Assert.assertTrue(slaveTimestamp <= masterTimestamp);

                    if (maxTolerance != -1 && slaveTimestamp != Numbers.LONG_NULL) {
                        long minSlaveTimestamp = masterTimestamp - (toleranceSeconds * Micros.SECOND_MICROS);
                        Assert.assertTrue("Slave timestamp " + Micros.toString(slaveTimestamp) + " is less than minimum allowed " + Micros.toString(masterTimestamp),
                                slaveTimestamp >= minSlaveTimestamp);
                    }
                }
            }
        }
    }

    private void testFuzz(int tsDuplicatePercentage) throws Exception {
        final Rnd rnd = TestUtils.generateRandom(LOG);
        setProperty(PropertyKey.CAIRO_SQL_ASOF_JOIN_EVACUATION_THRESHOLD, String.valueOf(rnd.nextInt(10) + 1));

        assertMemoryLeak(() -> {
            final int table1Size = rnd.nextPositiveInt() % 1000;
            final int table2Size = rnd.nextPositiveInt() % 1000;

            final TimestampDriver leftTimestampDriver = leftTableTimestampType.getDriver();
            final LongList masterMicros = new LongList();
            executeWithRewriteTimestamp("CREATE TABLE t1 (ts #TIMESTAMP, i INT, s SYMBOL, val INT, tk TIMESTAMP, tc #TIMESTAMP) timestamp(ts) partition by day bypass wal", leftTableTimestampType.getTypeName());
            long ts = leftTimestampDriver.parseFloorLiteral("2000-01-01T00:00:00.000Z");
            ts += leftTimestampDriver.fromHours((int) (rnd.nextLong() % 48));
            for (int i = 0; i < table1Size; i++) {
                if (rnd.nextInt(100) < tsDuplicatePercentage) {
                    ts += leftTimestampDriver.fromHours((int) rnd.nextLong(24));
                }
                String symbol = "s_" + rnd.nextInt(10);
                int val = rnd.nextInt(20);
                final long tsMicros = leftTimestampDriver.toMicros(ts);
                masterMicros.add(tsMicros);
                execute("INSERT INTO t1 values (" + ts + ", " + i + ", '" + symbol + "', " + val + ", " + masterTk(rnd, tsMicros) + ", " + ts + ");");
            }

            final TimestampDriver rightTimestampDriver = rightTableTimestampType.getDriver();
            executeWithRewriteTimestamp(
                    "CREATE TABLE t2 (ts #TIMESTAMP, i INT, s SYMBOL INDEX, val INT, tk TIMESTAMP) timestamp(ts) partition by day bypass wal",
                    rightTableTimestampType.getTypeName());
            ts = rightTimestampDriver.parseFloorLiteral("2000-01-01T00:00:00.000Z");
            ts += rightTimestampDriver.fromHours((int) rnd.nextLong(48));
            for (int i = 0; i < table2Size; i++) {
                if (rnd.nextInt(100) >= tsDuplicatePercentage) {
                    ts += rightTimestampDriver.fromHours((int) rnd.nextLong(24));
                }
                String symbol = "s_" + rnd.nextInt(10);
                int val = rnd.nextInt(20);
                execute("INSERT INTO t2 values (" + ts + ", " + i + ", '" + symbol + "', " + val + ", " + slaveTk(rnd, masterMicros) + ");");
            }

            assertDesignatedTimestampKeysRejected();
            assertResultSetsMatch0(rnd);
        });
    }

    private void testFuzzPartitionByNone(int tsDuplicatePercentage) throws Exception {
        final Rnd rnd = TestUtils.generateRandom(LOG);
        assertMemoryLeak(() -> {
            final int table1Size = rnd.nextPositiveInt() % 1000;
            final int table2Size = rnd.nextPositiveInt() % 1000;

            final TimestampDriver leftTimestampDriver = leftTableTimestampType.getDriver();
            final LongList masterMicros = new LongList();
            executeWithRewriteTimestamp("CREATE TABLE t1 (ts #TIMESTAMP, i INT, s SYMBOL, val INT, tk TIMESTAMP, tc #TIMESTAMP) timestamp(ts)", leftTableTimestampType.getTypeName());
            long ts = leftTimestampDriver.parseFloorLiteral("2000-01-01T00:00:00.000Z");
            ts += leftTimestampDriver.fromHours((int) (rnd.nextLong() % 48));
            for (int i = 0; i < table1Size; i++) {
                if (rnd.nextInt(100) >= tsDuplicatePercentage) {
                    ts += leftTimestampDriver.fromHours((int) rnd.nextLong(24));
                }
                String symbol = "s_" + rnd.nextInt(10);
                int val = rnd.nextInt(20);
                final long tsMicros = leftTimestampDriver.toMicros(ts);
                masterMicros.add(tsMicros);
                execute("INSERT INTO t1 values (" + ts + ", " + i + ", '" + symbol + "', " + val + ", " + masterTk(rnd, tsMicros) + ", " + ts + ");");
            }

            final TimestampDriver rightTimestampDriver = rightTableTimestampType.getDriver();
            executeWithRewriteTimestamp(
                    "CREATE TABLE t2 (ts #TIMESTAMP, i INT, s SYMBOL INDEX, val INT, tk TIMESTAMP) timestamp(ts)",
                    rightTableTimestampType.getTypeName());
            ts = rightTimestampDriver.parseFloorLiteral("2000-01-01T00:00:00.000Z");
            ts += rightTimestampDriver.fromHours((int) rnd.nextLong(48));
            for (int i = 0; i < table2Size; i++) {
                if (rnd.nextInt(100) >= tsDuplicatePercentage) {
                    ts += rightTimestampDriver.fromHours((int) rnd.nextLong(24));
                }
                String symbol = "s_" + rnd.nextInt(10);
                int val = rnd.nextInt(20);
                execute("INSERT INTO t2 values (" + ts + ", " + i + ", '" + symbol + "', " + val + ", " + slaveTk(rnd, masterMicros) + ");");
            }

            assertDesignatedTimestampKeysRejected();
            assertResultSetsMatch0(rnd);
        });
    }

    private enum HintType {
        NONE,
        MEMOIZED,
        MEMOIZED_DRIVEBY,
        INDEX,
        DENSE,
        LINEAR,
    }

    /**
     * Determines the number and types of columns in the ON clause.
     * Multi-column joins test different code paths in SqlCodeGenerator.
     */
    private enum JoinKeyType {
        /**
         * Single symbol column: ON s (or ON t1.s = t2.s2)
         */
        SINGLE_SYMBOL,
        /**
         * Symbol + int columns: ON (t1.s = t2.s) AND (t1.val = t2.val)
         * Tests multi-column join with symbol optimization disabled.
         */
        SYMBOL_AND_INT,
        /**
         * Symbol + timestamp columns: ON (t1.s = t2.s) AND (t1.ts = t2.ts)
         * The planner rejects the designated timestamp as one of several keys.
         */
        SYMBOL_AND_TIMESTAMP,
        /**
         * Copy of the designated timestamp, of its type, and a TIMESTAMP column that share one slave
         * column: ON (t1.tc = t2.tk) AND (t1.tk = t2.tk). The join looks up one of the keys and checks
         * that t1.tc and t1.tk agree.
         */
        TIMESTAMP_COPY_SHARING_SLAVE_COLUMN,
        /**
         * Designated timestamp and another timestamp column that share one slave column:
         * ON (t1.ts = t2.tk) AND (t1.tk = t2.tk), which the planner rejects.
         */
        TIMESTAMP_SHARING_SLAVE_COLUMN,
    }

    private enum JoinType {
        ASOF, ASOF_NONKEYED, LT_NONKEYED, LT
    }

    private enum LimitType {
        NO_LIMIT,
        POSITIVE_LIMIT,
        NEGATIVE_LIMIT
    }

    private enum NumIntervals {
        ZERO, ONE, MANY
    }

    private enum ProjectionType {
        NONE,
        CROSS_COLUMN,
        RENAME_COLUMN,
        ADD_COLUMN,
        REMOVE_SYMBOL_COLUMN,
        REMOVE_TIMESTAMP_COLUMN
    }
}
