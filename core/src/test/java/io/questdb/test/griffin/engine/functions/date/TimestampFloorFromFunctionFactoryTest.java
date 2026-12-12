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
import io.questdb.griffin.engine.functions.columns.TimestampColumn;
import io.questdb.griffin.engine.functions.date.TimestampFloorOffsetFunction;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

public class TimestampFloorFromFunctionFactoryTest extends AbstractCairoTest {

    @Test
    public void testBasicFlooring() throws Exception {
        assertMemoryLeak(() -> {
            assertQuery("select timestamp_floor('5d', '2018-01-01T00:00:00.000000Z')")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            timestamp_floor
                            2017-12-30T00:00:00.000000Z
                            """);
            assertQuery("select timestamp_floor('5d', '2018-01-01T00:00:00.000000Z', '2018-01-01T00:00:00.000000Z')")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            timestamp_floor
                            2018-01-01T00:00:00.000000Z
                            """);

            assertQuery("select timestamp_floor('5d', '2018-01-01T00:00:00.000000123Z')")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            timestamp_floor
                            2017-12-30T00:00:00.000000000Z
                            """);
            assertQuery("select timestamp_floor('5d', '2018-01-01T00:00:00.000000123Z', '2018-01-01T00:00:00.000000Z')")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            timestamp_floor
                            2018-01-01T00:00:00.000000000Z
                            """);
        });
    }

    @Test
    public void testDaysFloorWithStride() throws Exception {
        assertMemoryLeak(() -> {
            assertQuery("select timestamp_floor('3d', '2016-02-10T16:18:22.862145Z', '2016-02-10T00:00:00Z')")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            timestamp_floor
                            2016-02-10T00:00:00.000000Z
                            """);
            assertQuery("select timestamp_floor('3d', '2016-03-10T16:18:22.862145Z', '2016-02-10T00:00:00Z')")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            timestamp_floor
                            2016-03-08T00:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testEpochOrigin() throws Exception {
        // FROM at the epoch clamps earlier values to Thursday. Calendar weeks start on Monday.
        record Grid(String unit, ObjList<String> calendar, ObjList<String> fromEpoch) {
        }
        final ObjList<Grid> grids = new ObjList<>(
                new Grid("w",
                        new ObjList<>("1969-12-15", "1969-12-29", "1969-12-29", "1970-01-05", "1970-01-12", "1970-03-30", "1970-04-27"),
                        new ObjList<>("1970-01-01", "1970-01-01", "1970-01-01", "1970-01-08", "1970-01-08", "1970-03-26", "1970-04-30")),
                new Grid("2w",
                        new ObjList<>("1969-12-15", "1969-12-29", "1969-12-29", "1969-12-29", "1970-01-12", "1970-03-23", "1970-04-20"),
                        new ObjList<>("1970-01-01", "1970-01-01", "1970-01-01", "1970-01-01", "1970-01-01", "1970-03-26", "1970-04-23")),
                new Grid("1M",
                        new ObjList<>("1969-12-01", "1970-01-01", "1970-01-01", "1970-01-01", "1970-01-01", "1970-03-01", "1970-05-01"),
                        new ObjList<>("1970-01-01", "1970-01-01", "1970-01-01", "1970-01-01", "1970-01-01", "1970-03-01", "1970-05-01")),
                new Grid("3M",
                        new ObjList<>("1969-10-01", "1970-01-01", "1970-01-01", "1970-01-01", "1970-01-01", "1970-01-01", "1970-04-01"),
                        new ObjList<>("1970-01-01", "1970-01-01", "1970-01-01", "1970-01-01", "1970-01-01", "1970-01-01", "1970-04-01")),
                new Grid("3d",
                        new ObjList<>("1969-12-20", "1970-01-01", "1970-01-04", "1970-01-07", "1970-01-13", "1970-03-29", "1970-05-01"),
                        new ObjList<>("1970-01-01", "1970-01-01", "1970-01-04", "1970-01-07", "1970-01-13", "1970-03-29", "1970-05-01"))
        );
        assertMemoryLeak(() -> {
            for (int precision = 0; precision < 2; precision++) {
                final String type = precision == 0 ? "TIMESTAMP" : "TIMESTAMP_NS";
                final String midnight = precision == 0 ? "T00:00:00.000000Z" : "T00:00:00.000000000Z";
                execute("DROP TABLE IF EXISTS t");
                execute("CREATE TABLE t (ts " + type + ")");
                execute("""
                        INSERT INTO t VALUES
                        ('1969-12-20T10:00:00Z'), ('1970-01-01T00:00:00Z'), ('1970-01-04T12:00:00Z'), ('1970-01-08T00:00:00Z'),
                        ('1970-01-14T06:00:00Z'), ('1970-03-31T23:00:00Z'), ('1970-05-02T00:00:00Z')
                        """);
                for (int i = 0; i < grids.size(); i++) {
                    final Grid grid = grids.getQuick(i);
                    final StringBuilder expected = new StringBuilder("c\tf\to\tu\tn\n");
                    for (int j = 0; j < grid.calendar().size(); j++) {
                        final String c = grid.calendar().getQuick(j) + midnight;
                        final String f = grid.fromEpoch().getQuick(j) + midnight;
                        expected.append(c).append('\t').append(f).append('\t').append(f).append('\t').append(f).append('\t').append(c).append('\n');
                    }
                    final String unit = grid.unit();
                    assertQuery("SELECT timestamp_floor('" + unit + "', ts) c, timestamp_floor('" + unit + "', ts, '1970-01-01') f, "
                            + "timestamp_floor('" + unit + "', ts, '1970-01-01', '00:00', null) o, "
                            + "timestamp_floor_utc('" + unit + "', ts, '1970-01-01', '00:00', null) u, "
                            + "timestamp_floor('" + unit + "', ts, null, '00:00', null) n FROM t")
                            .noLeakCheck()
                            .expectSize()
                            .returns(expected);
                }
            }
        });
    }

    @Test
    public void testHoursFloorWithStride() throws Exception {
        assertMemoryLeak(() -> {
            assertQuery("select timestamp_floor('3h', '2016-02-10T01:18:22.862145Z', '2016-02-10T00:00:00Z')")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            timestamp_floor
                            2016-02-10T00:00:00.000000Z
                            """);
            assertQuery("select timestamp_floor('3h', '2016-02-10T16:18:22.862145Z', '2016-02-10T00:00:00Z')")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            timestamp_floor
                            2016-02-10T15:00:00.000000Z
                            """);
        });

        assertMemoryLeak(() -> {
            assertQuery("select timestamp_floor('3h', '2016-02-10T01:18:22.862145123Z', '2016-02-10T00:00:00Z')")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            timestamp_floor
                            2016-02-10T00:00:00.000000000Z
                            """);
            assertQuery("select timestamp_floor('3h', '2016-02-10T16:18:22.862145123Z', '2016-02-10T00:00:00Z')")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            timestamp_floor
                            2016-02-10T15:00:00.000000000Z
                            """);
        });
    }

    @Test
    public void testInvalidUnit() throws Exception {
        assertMemoryLeak(() -> {
            assertQuery("select timestamp_floor(null, '2016-02-10T01:18:22.862145Z', '2016-02-10T00:00:00Z')")
                    .noLeakCheck()
                    .fails(23, "invalid unit 'null'");
            assertQuery("select timestamp_floor('', '2016-02-10T01:18:22.862145Z', '2016-02-10T00:00:00Z')")
                    .noLeakCheck()
                    .fails(23, "invalid unit ''");
            assertQuery("select timestamp_floor('5min', '2016-02-10T01:18:22.862145Z', '2016-02-10T00:00:00Z')")
                    .noLeakCheck()
                    .fails(23, "Invalid unit: 5min");
        });
    }

    @Test
    public void testMicrosecondsFloorWithStride() throws Exception {
        assertMemoryLeak(() -> {
            assertQuery("select timestamp_floor('3U', '2016-02-10T16:18:18.862144Z', '2016-02-10T16:18:18.123456Z')")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            timestamp_floor
                            2016-02-10T16:18:18.862143Z
                            """);
            assertQuery("select timestamp_floor('3U', '2016-02-10T16:18:18.862145Z', '2016-02-10T16:18:18.862144Z')")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            timestamp_floor
                            2016-02-10T16:18:18.862144Z
                            """);

            assertQuery("select timestamp_floor('3U', '2016-02-10T16:18:18.862144123Z', '2016-02-10T16:18:18.123456789Z')")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            timestamp_floor
                            2016-02-10T16:18:18.862143789Z
                            """);
            assertQuery("select timestamp_floor('3U', '2016-02-10T16:18:18.862145123Z', '2016-02-10T16:18:18.862144789Z')")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            timestamp_floor
                            2016-02-10T16:18:18.862144789Z
                            """);
        });
    }

    @Test
    public void testMillisecondsFloorWithStride() throws Exception {
        assertMemoryLeak(() -> {
            assertQuery("select timestamp_floor('3T', '2016-02-10T16:18:22.862145Z', '2016-02-10T16:18:22.850000Z')")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            timestamp_floor
                            2016-02-10T16:18:22.862000Z
                            """);
            assertQuery("select timestamp_floor('3T', '2016-02-10T16:18:22.862145Z', '2016-02-10T00:00:00Z')")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            timestamp_floor
                            2016-02-10T16:18:22.860000Z
                            """);

            assertQuery("select timestamp_floor('3T', '2016-02-10T16:18:22.862145123Z', '2016-02-10T16:18:22.850000Z')")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            timestamp_floor
                            2016-02-10T16:18:22.862000000Z
                            """);
            assertQuery("select timestamp_floor('3T', '2016-02-10T16:18:22.862145123Z', '2016-02-10T00:00:00Z')")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            timestamp_floor
                            2016-02-10T16:18:22.860000000Z
                            """);
        });
    }

    @Test
    public void testMinutesFloorWithStride() throws Exception {
        assertMemoryLeak(() -> {
            assertQuery("select timestamp_floor('6m', '2016-02-10T16:18:22.862145Z', '2016-02-10T16:00:00Z')")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            timestamp_floor
                            2016-02-10T16:18:00.000000Z
                            """);
            assertQuery("select timestamp_floor('6m', '2016-02-10T16:02:00.000000Z', '2016-02-10T16:00:00Z')")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            timestamp_floor
                            2016-02-10T16:00:00.000000Z
                            """);

            assertQuery("select timestamp_floor('6m', '2016-02-10T16:18:22.862145123Z', '2016-02-10T16:00:00Z')")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            timestamp_floor
                            2016-02-10T16:18:00.000000000Z
                            """);
            assertQuery("select timestamp_floor('6m', '2016-02-10T16:02:00.000000123Z', '2016-02-10T16:00:00Z')")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            timestamp_floor
                            2016-02-10T16:00:00.000000000Z
                            """);
        });
    }

    @Test
    public void testMonthsAndYearsFloorNearMaxNanosTimestamp() throws Exception {
        // The bucket after the value would start after the largest nanosecond timestamp,
        // 2262-04-11T23:47:16.854775807Z. Its start must not wrap around to 1677.
        assertMemoryLeak(() -> {
            assertQuery("SELECT timestamp_floor('1M', '2262-04-10T00:00:00.000000000Z'::TIMESTAMP_NS, '2024-01-15T00:00:00Z')")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            timestamp_floor
                            2262-03-15T00:00:00.000000000Z
                            """);
            assertQuery("SELECT timestamp_floor('1y', '2262-03-01T00:00:00.000000000Z'::TIMESTAMP_NS, '2024-06-01T00:00:00Z')")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            timestamp_floor
                            2261-06-01T00:00:00.000000000Z
                            """);

            execute("CREATE TABLE x (ts TIMESTAMP_NS)");
            execute("INSERT INTO x VALUES ('2262-04-10T00:00:00.000000000Z'), ('2262-04-11T23:00:00.000000000Z')");
            assertQuery("SELECT timestamp_floor('1M', ts, '2024-01-15T00:00:00Z') month, timestamp_floor('1y', ts, '2024-06-01T00:00:00Z') year FROM x")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            month\tyear
                            2262-03-15T00:00:00.000000000Z\t2261-06-01T00:00:00.000000000Z
                            2262-03-15T00:00:00.000000000Z\t2261-06-01T00:00:00.000000000Z
                            """);
        });
    }

    @Test
    public void testMonthsFloorWithStride() throws Exception {
        assertMemoryLeak(() -> {
            assertQuery("select timestamp_floor('3M', '2016-02-10T16:18:22.862145123Z', '2016-02-10T00:00:00Z')")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            timestamp_floor
                            2016-02-10T00:00:00.000000000Z
                            """);
            assertQuery("select timestamp_floor('3M', '2016-07-10T16:18:22.862145123Z', '2016-02-10T00:00:00Z')")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            timestamp_floor
                            2016-05-10T00:00:00.000000000Z
                            """);
        });
    }

    @Test
    public void testNanosecondsFloorWithStride() throws Exception {
        assertMemoryLeak(() -> {
            assertQuery("select timestamp_floor('3n', '2016-02-10T16:18:18.862144Z', '2016-02-10T16:18:18.123456Z')")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            timestamp_floor
                            2016-02-10T16:18:18.862143Z
                            """);
            assertQuery("select timestamp_floor('3n', '2016-02-10T16:18:18.862145Z', '2016-02-10T16:18:18.862144Z')")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            timestamp_floor
                            2016-02-10T16:18:18.862144Z
                            """);

            assertQuery("select timestamp_floor('3n', '2016-02-10T16:18:18.862144123Z', '2016-02-10T16:18:18.123456789Z')")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            timestamp_floor
                            2016-02-10T16:18:18.862144122Z
                            """);
            assertQuery("select timestamp_floor('3n', '2016-02-10T16:18:18.862145123Z', '2016-02-10T16:18:18.862144789Z')")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            timestamp_floor
                            2016-02-10T16:18:18.862145122Z
                            """);

            assertQuery("select timestamp_floor('10000n', '2016-02-10T16:18:18.862145123Z', null)")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            timestamp_floor
                            2016-02-10T16:18:18.862140000Z
                            """);
        });
    }

    @Test
    public void testNullFrom() throws Exception {
        assertMemoryLeak(() -> assertQuery("select timestamp_floor('5d', '2018-01-01T00:00:00.000000Z', null)")
                .noLeakCheck()
                .expectSize()
                .returns("""
                        timestamp_floor
                        2017-12-30T00:00:00.000000Z
                        """));

        assertMemoryLeak(() -> assertQuery("select timestamp_floor('5d', '2018-01-01T00:00:00.000000000Z', null)")
                .noLeakCheck()
                .expectSize()
                .returns("""
                        timestamp_floor
                        2017-12-30T00:00:00.000000000Z
                        """));
    }

    @Test
    public void testOrderRequiresPositiveWeekStride() {
        // SQL rejects zero strides at bind time. Direct callers can still ask the function about order.
        final TimestampColumn ts = TimestampColumn.newInstance(0, ColumnType.TIMESTAMP_NANO);
        try (TimestampFloorOffsetFunction floor = new TimestampFloorOffsetFunction("timestamp_floor", ts, 'w', 0, 0, ColumnType.TIMESTAMP_NANO)) {
            Assert.assertFalse(floor.preservesTimestampOrder());
        }
    }

    @Test
    public void testSecondsFloorWithStride() throws Exception {
        assertMemoryLeak(() -> {
            assertQuery("select timestamp_floor('6s', '2016-02-10T16:18:22.862145Z', '2016-02-10T00:00:00Z')")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            timestamp_floor
                            2016-02-10T16:18:18.000000Z
                            """);
            assertQuery("select timestamp_floor('6s', '2016-02-10T00:00:04.862145Z', '2016-02-10T00:00:00Z')")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            timestamp_floor
                            2016-02-10T00:00:00.000000Z
                            """);

            assertQuery("select timestamp_floor('6s', '2016-02-10T16:18:22.862145123Z', '2016-02-10T00:00:00Z')")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            timestamp_floor
                            2016-02-10T16:18:18.000000000Z
                            """);
            assertQuery("select timestamp_floor('6s', '2016-02-10T00:00:04.862145123Z', '2016-02-10T00:00:00Z')")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            timestamp_floor
                            2016-02-10T00:00:00.000000000Z
                            """);
        });
    }

    @Test
    public void testUnsupportedOriginUnit() {
        Assert.assertNull(ColumnType.getTimestampDriver(ColumnType.TIMESTAMP_MICRO).getTimestampFloorFromOriginMethod('?'));
        Assert.assertNull(ColumnType.getTimestampDriver(ColumnType.TIMESTAMP_NANO).getTimestampFloorFromOriginMethod('?'));
    }

    @Test
    public void testWeeksFloorWithStride() throws Exception {
        assertMemoryLeak(() -> {
            assertQuery("select timestamp_floor('3w', '2016-02-10T16:18:22.862145Z', '2016-02-10T00:00:00Z')")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            timestamp_floor
                            2016-02-10T00:00:00.000000Z
                            """);
            assertQuery("select timestamp_floor('3w', '2016-03-10T16:18:22.862145Z', '2016-02-10T00:00:00Z')")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            timestamp_floor
                            2016-03-02T00:00:00.000000Z
                            """);

            assertQuery("select timestamp_floor('3w', '2016-02-10T16:18:22.862145123Z', '2016-02-10T00:00:00Z')")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            timestamp_floor
                            2016-02-10T00:00:00.000000000Z
                            """);
            assertQuery("select timestamp_floor('3w', '2016-03-10T16:18:22.862145123Z', '2016-02-10T00:00:00Z')")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            timestamp_floor
                            2016-03-02T00:00:00.000000000Z
                            """);
        });
    }

    @Test
    public void testYearsFloorWithStride() throws Exception {
        assertMemoryLeak(() -> {
            assertQuery("select timestamp_floor('2y', '2016-02-10T16:18:22.862145Z', '2016-02-10T16:00:00Z')")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            timestamp_floor
                            2016-02-10T16:00:00.000000Z
                            """);
            assertQuery("select timestamp_floor('2y', '2019-02-10T16:02:00.000000Z', '2016-02-10T16:00:00Z')")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            timestamp_floor
                            2018-02-10T16:00:00.000000Z
                            """);

            assertQuery("select timestamp_floor('2y', '2016-02-10T16:18:22.862145123Z', '2016-02-10T16:00:00Z')")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            timestamp_floor
                            2016-02-10T16:00:00.000000000Z
                            """);
            assertQuery("select timestamp_floor('2y', '2019-02-10T16:02:00.000000123Z', '2016-02-10T16:00:00Z')")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            timestamp_floor
                            2018-02-10T16:00:00.000000000Z
                            """);
        });
    }
}
