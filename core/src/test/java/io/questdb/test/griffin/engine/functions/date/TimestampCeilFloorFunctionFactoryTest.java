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

package io.questdb.test.griffin.engine.functions.date;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.FunctionFactoryCache;
import io.questdb.griffin.FunctionParser;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.functions.MonotonicTimestampFunction;
import io.questdb.griffin.engine.functions.date.TimestampCeilFunctionFactory;
import io.questdb.std.Interval;
import io.questdb.std.Numbers;
import io.questdb.test.griffin.BaseFunctionFactoryTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class TimestampCeilFloorFunctionFactoryTest extends BaseFunctionFactoryTest {
    private static final long MAX = Long.MAX_VALUE;
    private static final long NULL = Numbers.LONG_NULL;

    @Test
    public void testCeilInvalidKind() throws Exception {
        assertMemoryLeak(() -> {
            try {
                assertExceptionNoLeakCheck("select timestamp_ceil('o', null)");
            } catch (SqlException e) {
                Assert.assertEquals(22, e.getPosition());
                TestUtils.assertContains(e.getFlyweightMessage(), "invalid unit 'o'");
            }
        });
    }

    @Test
    public void testCeilInvertsTheSaturatedTopBucket() throws Exception {
        assertMemoryLeak(() -> {
            // ceil(t) = floor(t) + S. The top bucket [topFloor, MAX], topFloor = floor(MAX / S) * S, rounds past MAX,
            // so its ceiling saturates at MAX. MIN + 1 = -MAX lies in the bucket below -topFloor, whose ceiling is
            // -topFloor.
            // micros 'd': S = 86_400_000_000, topFloor = 106_751_991 * S
            assertCeilTopBucket(ColumnType.TIMESTAMP_MICRO, 'd', 86_400_000_000L, 9_223_372_022_400_000_000L);
            // micros 'h': S = 3_600_000_000, topFloor = 2_562_047_788 * S
            assertCeilTopBucket(ColumnType.TIMESTAMP_MICRO, 'h', 3_600_000_000L, 9_223_372_036_800_000_000L);
            // nanos 'm': S = 60_000_000_000, topFloor = 153_722_867 * S
            assertCeilTopBucket(ColumnType.TIMESTAMP_NANO, 'm', 60_000_000_000L, 9_223_372_020_000_000_000L);

            // weeks start on Mondays, not at multiples of their width from the epoch, so no interval inverts them
            try (Function ceil = parseCeil(ColumnType.TIMESTAMP_MICRO, 'w')) {
                final MonotonicTimestampFunction monotonic = (MonotonicTimestampFunction) ceil;
                for (long[] bounds : new long[][]{{NULL, MAX}, {0, MAX}, {NULL, 0}, {-9_223_371_705_709_551_616L, MAX}}) {
                    Assert.assertEquals(MonotonicTimestampFunction.NONE, monotonic.invertTimestampInterval(new Interval(bounds[0], bounds[1])));
                }
            }
        });
    }

    @Test
    public void testCeilNullKind() throws Exception {
        assertMemoryLeak(() -> {
            try {
                assertExceptionNoLeakCheck("select timestamp_ceil(null, null)");
            } catch (SqlException e) {
                Assert.assertEquals(22, e.getPosition());
                TestUtils.assertContains(e.getFlyweightMessage(), "invalid unit 'null'");
            }
        });
    }

    @Test
    public void testFloorEmptyStrKind() throws Exception {
        assertMemoryLeak(() -> {
            try {
                assertExceptionNoLeakCheck("select timestamp_floor('', null)");
            } catch (SqlException e) {
                Assert.assertEquals(23, e.getPosition());
                TestUtils.assertContains(e.getFlyweightMessage(), "invalid unit ''");
            }
        });
    }

    @Test
    public void testFloorInvalidKind() throws Exception {
        assertMemoryLeak(() -> {
            try {
                assertExceptionNoLeakCheck("select timestamp_floor('z', null)");
            } catch (SqlException e) {
                Assert.assertEquals(23, e.getPosition());
                TestUtils.assertContains(e.getFlyweightMessage(), "invalid unit 'z'");
            }
        });
    }

    @Test
    public void testFloorInvalidMinutesKind() throws Exception {
        assertMemoryLeak(() -> {
            try {
                assertExceptionNoLeakCheck("select timestamp_floor('-3m', null)");
            } catch (SqlException e) {
                Assert.assertEquals(23, e.getPosition());
                TestUtils.assertContains(e.getFlyweightMessage(), "invalid unit '-3m'");
            }
            try {
                assertExceptionNoLeakCheck("select timestamp_floor('0Y', null)");
            } catch (SqlException e) {
                Assert.assertEquals(23, e.getPosition());
                TestUtils.assertContains(e.getFlyweightMessage(), "invalid unit '0Y'");
            }
        });
    }

    @Test
    public void testFloorNullKind() throws Exception {
        assertMemoryLeak(() -> {
            try {
                assertExceptionNoLeakCheck("select timestamp_floor(null, null)");
            } catch (SqlException e) {
                Assert.assertEquals(23, e.getPosition());
                TestUtils.assertContains(e.getFlyweightMessage(), "invalid unit 'null'");
            }
        });
    }

    @Test
    public void testFloorStrideRange() throws Exception {
        assertStrideRange("TIMESTAMP", 'd', 86_400_000_000L);
        assertStrideRange("TIMESTAMP", 'w', 604_800_000_000L);
        assertStrideRange("TIMESTAMP_NS", 'm', 60_000_000_000L);
        assertStrideRange("TIMESTAMP_NS", 'h', 3_600_000_000_000L);
        assertStrideRange("TIMESTAMP_NS", 'd', 86_400_000_000_000L);
        assertStrideRange("TIMESTAMP_NS", 'w', 604_800_000_000_000L);
    }

    @Test
    public void testSimple() throws Exception {
        assertMemoryLeak(
                () -> {
                    assertQuery("with t as (\n" +
                            "   select cast('2016-02-10T16:18:22.862145Z' as timestamp) ts\n" +
                            ")\n" +
                            "select\n" +
                            "  ts\n" +
                            "  , timestamp_ceil('n', ts) c_nano\n" +
                            "  , timestamp_ceil('U', ts) c_micro\n" +
                            "  , timestamp_ceil('T', ts) c_milli\n" +
                            "  , timestamp_ceil('s', ts) c_second\n" +
                            "  , timestamp_ceil('m', ts) c_minute\n" +
                            "  , timestamp_ceil('h', ts) c_hour\n" +
                            "  , timestamp_ceil('d', ts) c_day\n" +
                            "  , timestamp_ceil('M', ts) c_month\n" +
                            "  , timestamp_ceil('w', ts) c_week\n" +
                            "  , timestamp_ceil('y', ts) c_year\n" +
                            "  , timestamp_ceil('y', null) c_null\n" +
                            "  , timestamp_floor('n', ts) f_nano\n" +
                            "  , timestamp_floor('U', ts) f_micro\n" +
                            "  , timestamp_floor('T', ts) f_milli\n" +
                            "  , timestamp_floor('s', ts) f_second\n" +
                            "  , timestamp_floor('m', ts) f_minute\n" +
                            "  , timestamp_floor('h', ts) f_hour\n" +
                            "  , timestamp_floor('d', ts) f_day\n" +
                            "  , timestamp_floor('M', ts) f_month\n" +
                            "  , timestamp_floor('w', ts) f_week\n" +
                            "  , timestamp_floor('y', ts) f_year\n" +
                            "  , timestamp_floor('y', null) f_null\n" +
                            "  from t\n")
                            .noLeakCheck()
                            .expectSize()
                            .returns("ts\tc_nano\tc_micro\tc_milli\tc_second\tc_minute\tc_hour\tc_day\tc_month\tc_week\tc_year\tc_null\tf_nano\tf_micro\tf_milli\tf_second\tf_minute\tf_hour\tf_day\tf_month\tf_week\tf_year\tf_null\n" +
                                    "2016-02-10T16:18:22.862145Z\t2016-02-10T16:18:22.862145Z\t2016-02-10T16:18:22.862145Z\t2016-02-10T16:18:22.863000Z\t2016-02-10T16:18:23.000000Z\t2016-02-10T16:19:00.000000Z\t2016-02-10T17:00:00.000000Z\t2016-02-11T00:00:00.000000Z\t2016-03-01T00:00:00.000000Z\t2016-02-15T00:00:00.000000Z\t2017-01-01T00:00:00.000000Z\t\t2016-02-10T16:18:22.862145Z\t2016-02-10T16:18:22.862145Z\t2016-02-10T16:18:22.862000Z\t2016-02-10T16:18:22.000000Z\t2016-02-10T16:18:00.000000Z\t2016-02-10T16:00:00.000000Z\t2016-02-10T00:00:00.000000Z\t2016-02-01T00:00:00.000000Z\t2016-02-08T00:00:00.000000Z\t2016-01-01T00:00:00.000000Z\t\n");

                    assertQuery("with t as (\n" +
                            "   select cast('2016-02-10T16:18:22.862145123Z' as timestamp_ns) ts\n" +
                            ")\n" +
                            "select\n" +
                            "  ts\n" +
                            "  , timestamp_ceil('n', ts) c_nano\n" +
                            "  , timestamp_ceil('U', ts) c_micro\n" +
                            "  , timestamp_ceil('T', ts) c_milli\n" +
                            "  , timestamp_ceil('s', ts) c_second\n" +
                            "  , timestamp_ceil('m', ts) c_minute\n" +
                            "  , timestamp_ceil('h', ts) c_hour\n" +
                            "  , timestamp_ceil('d', ts) c_day\n" +
                            "  , timestamp_ceil('M', ts) c_month\n" +
                            "  , timestamp_ceil('w', ts) c_week\n" +
                            "  , timestamp_ceil('y', ts) c_year\n" +
                            "  , timestamp_ceil('y', null) c_null\n" +
                            "  , timestamp_ceil('n', ts) f_nano\n" +
                            "  , timestamp_floor('U', ts) f_micro\n" +
                            "  , timestamp_floor('T', ts) f_milli\n" +
                            "  , timestamp_floor('s', ts) f_second\n" +
                            "  , timestamp_floor('m', ts) f_minute\n" +
                            "  , timestamp_floor('h', ts) f_hour\n" +
                            "  , timestamp_floor('d', ts) f_day\n" +
                            "  , timestamp_floor('M', ts) f_month\n" +
                            "  , timestamp_floor('w', ts) f_week\n" +
                            "  , timestamp_floor('y', ts) f_year\n" +
                            "  , timestamp_floor('y', null) f_null\n" +
                            "  from t\n")
                            .noLeakCheck()
                            .expectSize()
                            .returns("ts\tc_nano\tc_micro\tc_milli\tc_second\tc_minute\tc_hour\tc_day\tc_month\tc_week\tc_year\tc_null\tf_nano\tf_micro\tf_milli\tf_second\tf_minute\tf_hour\tf_day\tf_month\tf_week\tf_year\tf_null\n" +
                                    "2016-02-10T16:18:22.862145123Z\t2016-02-10T16:18:22.862145123Z\t2016-02-10T16:18:22.862146000Z\t2016-02-10T16:18:22.863000000Z\t2016-02-10T16:18:23.000000000Z\t2016-02-10T16:19:00.000000000Z\t2016-02-10T17:00:00.000000000Z\t2016-02-11T00:00:00.000000000Z\t2016-03-01T00:00:00.000000000Z\t2016-02-15T00:00:00.000000000Z\t2017-01-01T00:00:00.000000000Z\t\t2016-02-10T16:18:22.862145123Z\t2016-02-10T16:18:22.862145000Z\t2016-02-10T16:18:22.862000000Z\t2016-02-10T16:18:22.000000000Z\t2016-02-10T16:18:00.000000000Z\t2016-02-10T16:00:00.000000000Z\t2016-02-10T00:00:00.000000000Z\t2016-02-01T00:00:00.000000000Z\t2016-02-08T00:00:00.000000000Z\t2016-01-01T00:00:00.000000000Z\t\n");
                });
    }

    @Test
    public void testSimpleFloorWithStride() throws Exception {
        assertMemoryLeak(() -> {
            assertQuery("with t as (\n" +
                    "   select cast('2016-02-10T16:18:22.862145Z' as timestamp) ts\n" +
                    ")\n" +
                    "select\n" +
                    "  ts\n" +
                    "  , timestamp_floor('10U', ts) f_micro\n" +
                    "  , timestamp_floor('25T', ts) f_milli\n" +
                    "  , timestamp_floor('20s', ts) f_second\n" +
                    "  , timestamp_floor('5m', ts) f_minute\n" +
                    "  , timestamp_floor('9h', ts) f_hour\n" +
                    "  , timestamp_floor('4d', ts) f_day\n" +
                    "  , timestamp_floor('3w', ts) f_week\n" +
                    "  from t\n")
                    .noLeakCheck()
                    .expectSize()
                    .returns("ts\tf_micro\tf_milli\tf_second\tf_minute\tf_hour\tf_day\tf_week\n" +
                            "2016-02-10T16:18:22.862145Z\t2016-02-10T16:18:22.862140Z\t2016-02-10T16:18:22.850000Z\t2016-02-10T16:18:20.000000Z\t2016-02-10T16:15:00.000000Z\t2016-02-10T15:00:00.000000Z\t2016-02-09T00:00:00.000000Z\t2016-02-08T00:00:00.000000Z\n");

            assertQuery("with t as (\n" +
                    "   select cast('2016-02-10T16:18:22.862145123Z' as timestamp_ns) ts\n" +
                    ")\n" +
                    "select\n" +
                    "  ts\n" +
                    "  , timestamp_floor('10U', ts) f_micro\n" +
                    "  , timestamp_floor('25T', ts) f_milli\n" +
                    "  , timestamp_floor('20s', ts) f_second\n" +
                    "  , timestamp_floor('5m', ts) f_minute\n" +
                    "  , timestamp_floor('9h', ts) f_hour\n" +
                    "  , timestamp_floor('4d', ts) f_day\n" +
                    "  , timestamp_floor('3w', ts) f_week\n" +
                    "  from t\n")
                    .noLeakCheck()
                    .expectSize()
                    .returns("ts\tf_micro\tf_milli\tf_second\tf_minute\tf_hour\tf_day\tf_week\n" +
                            "2016-02-10T16:18:22.862145123Z\t2016-02-10T16:18:22.862140000Z\t2016-02-10T16:18:22.850000000Z\t2016-02-10T16:18:20.000000000Z\t2016-02-10T16:15:00.000000000Z\t2016-02-10T15:00:00.000000000Z\t2016-02-09T00:00:00.000000000Z\t2016-02-08T00:00:00.000000000Z\n");
        });
    }

    private static void assertCeilInvert(
            Function ceil,
            long lo,
            long hi,
            int expectedGrade,
            long expectedLo,
            long expectedHi,
            long[] probes
    ) {
        final Interval interval = new Interval(lo, hi);
        final int grade = ((MonotonicTimestampFunction) ceil).invertTimestampInterval(interval);
        final String bounds = "[" + lo + ", " + hi + "]";
        Assert.assertEquals(bounds, expectedGrade, grade);
        if (grade == MonotonicTimestampFunction.NONE) {
            return;
        }
        Assert.assertEquals(bounds, expectedLo, interval.getLo());
        Assert.assertEquals(bounds, expectedHi, interval.getHi());
        final ProbeRecord record = new ProbeRecord();
        for (long t : probes) {
            record.value = t;
            final long value = ceil.getTimestamp(record);
            final boolean isMatched = value != NULL && (lo == NULL || value >= lo) && value <= hi;
            final boolean isInverted = (expectedLo == NULL || t >= expectedLo) && t <= expectedHi && expectedHi != NULL;
            Assert.assertEquals(bounds + " at " + t, isMatched, isInverted);
        }
    }

    private static void assertCeilTopBucket(int timestampType, char unit, long width, long topFloor) throws SqlException {
        final long[] probes = {
                NULL + 1, NULL + 2, -topFloor - 1, -topFloor, -width - 1, -width, -1, 0, 1,
                topFloor - width, topFloor - 1, topFloor, MAX - 1, MAX
        };
        try (Function ceil = parseCeil(timestampType, unit)) {
            final ProbeRecord record = new ProbeRecord();
            record.value = NULL + 1;
            Assert.assertEquals(-topFloor, ceil.getTimestamp(record));
            record.value = topFloor - 1;
            Assert.assertEquals(topFloor, ceil.getTimestamp(record));
            for (long t : new long[]{topFloor, MAX - 1, MAX}) {
                record.value = t;
                Assert.assertEquals(MAX, ceil.getTimestamp(record));
            }

            assertCeilInvert(ceil, NULL, MAX, MonotonicTimestampFunction.EXACT, NULL, MAX, probes);
            // only an unbounded hi holds the saturated ceiling of the top bucket
            assertCeilInvert(ceil, 0, MAX, MonotonicTimestampFunction.EXACT, -width, MAX, probes);
            assertCeilInvert(ceil, NULL, MAX - 1, MonotonicTimestampFunction.EXACT, NULL, topFloor - 1, probes);
            assertCeilInvert(ceil, NULL, topFloor, MonotonicTimestampFunction.EXACT, NULL, topFloor - 1, probes);
            assertCeilInvert(ceil, topFloor + 1, MAX, MonotonicTimestampFunction.EXACT, topFloor, MAX, probes);
            assertCeilInvert(ceil, MAX, MAX, MonotonicTimestampFunction.EXACT, topFloor, MAX, probes);
            assertCeilInvert(ceil, topFloor + 1, MAX - 1, MonotonicTimestampFunction.EXACT, topFloor, topFloor - 1, probes);
            // at the bottom, the bucket start below lo lies below the long range and lets every value through
            assertCeilInvert(ceil, NULL + 1, MAX, MonotonicTimestampFunction.EXACT, NULL, MAX, probes);
            assertCeilInvert(ceil, -topFloor, MAX - 1, MonotonicTimestampFunction.EXACT, NULL, topFloor - 1, probes);
            assertCeilInvert(ceil, -topFloor + 1, MAX, MonotonicTimestampFunction.EXACT, -topFloor, MAX, probes);
            assertCeilInvert(ceil, NULL, -topFloor, MonotonicTimestampFunction.EXACT, NULL, -topFloor - 1, probes);
            // no ceiling lies at or below hi
            assertCeilInvert(ceil, NULL, -topFloor - 1, MonotonicTimestampFunction.EXACT, MAX, NULL, probes);
            assertCeilInvert(ceil, NULL, NULL + 1, MonotonicTimestampFunction.EXACT, MAX, NULL, probes);
        }
    }

    private static Function parseCeil(int timestampType, char unit) throws SqlException {
        functions.clear();
        functions.add(new TimestampCeilFunctionFactory());
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata("ts", timestampType));
        final FunctionParser functionParser = new FunctionParser(configuration, new FunctionFactoryCache(configuration, functions));
        return parseFunction("timestamp_ceil('" + unit + "', ts)", metadata, functionParser);
    }

    private static class ProbeRecord implements Record {
        private long value;

        @Override
        public long getTimestamp(int col) {
            return value;
        }
    }

    private void assertStrideRange(String type, char unit, long width) throws Exception {
        final long maxStride = Long.MAX_VALUE / width;
        final long bucket = maxStride * width;
        // Monday 1969-12-29, three days before the epoch, starts the calendar weeks and the FROM grid
        final long monday = -3 * 86_400 * ("TIMESTAMP_NS".equals(type) ? 1_000_000_000L : 1_000_000L);
        final long calendarOrigin = unit == 'w' ? monday : 0;
        final String ts = "(-1L)::" + type;
        assertQuery("SELECT timestamp_floor('" + maxStride + unit + "', " + ts + ")::LONG a, "
                + "timestamp_floor('" + maxStride + unit + "', " + ts + ", '1969-12-29')::LONG b, "
                + "timestamp_floor('" + maxStride + unit + "', " + ts + ", null, '00:00', 'UTC')::LONG c")
                .expectSize()
                .returns("a\tb\tc\n"
                        + (calendarOrigin + Math.floorDiv(-1 - calendarOrigin, bucket) * bucket) + '\t'
                        + (monday + Math.floorDiv(-1 - monday, bucket) * bucket) + '\t'
                        + (calendarOrigin + Math.floorDiv(-1 - calendarOrigin, bucket) * bucket) + '\n');
        final String tooLarge = "'" + (maxStride + 1) + unit + "'";
        final String message = "stride is out of range for the timestamp type [stride=" + (maxStride + 1) + ", max=" + maxStride + ']';
        for (String sql : new String[]{
                "SELECT timestamp_floor(" + tooLarge + ", " + ts + ")",
                "SELECT timestamp_floor(" + tooLarge + ", " + ts + ", '1969-12-29')",
                "SELECT timestamp_floor(" + tooLarge + ", " + ts + ", null, '00:00', 'UTC')",
                "SELECT timestamp_floor_utc(" + tooLarge + ", " + ts + ", null, '00:00', 'Europe/Berlin')"
        }) {
            assertException(sql, sql.indexOf('\''), message);
        }
    }
}
