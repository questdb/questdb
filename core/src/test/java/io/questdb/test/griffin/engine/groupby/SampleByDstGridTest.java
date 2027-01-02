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

package io.questdb.test.griffin.engine.groupby;

import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.EntityColumnFilter;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.ListColumnFilter;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SingleSymbolFilter;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.engine.QueryProgress;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.functions.StrFunction;
import io.questdb.griffin.engine.functions.columns.IntColumn;
import io.questdb.griffin.engine.functions.columns.LongColumn;
import io.questdb.griffin.engine.functions.constants.StrConstant;
import io.questdb.griffin.engine.functions.groupby.SumLongGroupByFunction;
import io.questdb.griffin.engine.groupby.SampleByFillNoneNotKeyedRecordCursorFactory;
import io.questdb.griffin.engine.groupby.SampleByFillNoneRecordCursorFactory;
import io.questdb.griffin.engine.groupby.SampleByFirstLastRecordCursorFactory;
import io.questdb.griffin.engine.groupby.SampleByInterpolateRecordCursorFactory;
import io.questdb.griffin.engine.groupby.TimestampSamplerFactory;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

/**
 * A calendar SAMPLE BY grid with TIME ZONE starts each bucket at the first instant the local wall clock
 * reads the bucket's grid line or later, and every execution path floors to that grid.
 */
public class SampleByDstGridTest extends AbstractCairoTest {
    private static final String[] WINDOWS = {
            "2026-03-06T18:00", "2026-03-27T12:00", "2026-04-03T06:00", "2026-10-02T06:00", "2026-10-23T12:00", "2026-10-30T18:00"
    };

    @Test
    public void testNamedTimezoneWithNullOffsetStaysCalendarAligned() throws Exception {
        // Named TIME ZONE on a day+ stride with a null offsetFunc (both constant StrConstant.NULL
        // and runtime-null StrFunction) must keep calendar alignment to local midnight across DST,
        // rather than falling back to ALIGN TO FIRST OBSERVATION.
        // Directly instantiates legacy SampleBy*RecordCursorFactory classes over a PageFrameCursor base scan.
        withQueryEngine(QueryEngine.LEGACY, () -> assertMemoryLeak(() -> {
            execute("CREATE TABLE t (sym SYMBOL INDEX, k INT, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            // America/New_York springs forward on 2026-03-08 02:00 EST -> 03:00 EDT:
            //   2026-03-07 00:00 EST = 2026-03-07T05:00:00Z
            //   2026-03-08 00:00 EST = 2026-03-08T05:00:00Z
            //   2026-03-09 00:00 EDT = 2026-03-09T04:00:00Z
            execute("""
                    INSERT INTO t VALUES
                    ('a', 1, 10, '2026-03-07T14:30:00.000000Z'),
                    ('a', 1, 20, '2026-03-07T20:15:00.000000Z'),
                    ('a', 1, 30, '2026-03-09T14:30:00.000000Z')
                    """);

            final Function nullTs = MicrosTimestampDriver.INSTANCE.getTimestampConstantNull();
            final String expectedNotKeyed = """
                    ts\ts
                    2026-03-07T05:00:00.000000Z\t30
                    2026-03-09T04:00:00.000000Z\t30
                    """;
            final String expectedKeyed = """
                    ts\tk\ts
                    2026-03-07T05:00:00.000000Z\t1\t30
                    2026-03-09T04:00:00.000000Z\t1\t30
                    """;
            final String expectedFirstLast = """
                    ts\tf\tl
                    2026-03-07T05:00:00.000000Z\t10\t20
                    2026-03-09T04:00:00.000000Z\t30\t30
                    """;
            final String expectedInterpolate = """
                    ts\tk\ts
                    2026-03-07T05:00:00.000000Z\t1\t30
                    2026-03-08T05:00:00.000000Z\t1\t30
                    2026-03-09T04:00:00.000000Z\t1\t30
                    """;

            for (int mode = 0; mode < 2; mode++) {
                final boolean runtimeNullOffset = mode == 1;

                // 1. SampleByFillNoneNotKeyedRecordCursorFactory
                {
                    final GenericRecordMetadata meta = new GenericRecordMetadata();
                    meta.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP));
                    meta.add(new TableColumnMetadata("s", ColumnType.LONG));
                    meta.setTimestampIndex(0);
                    final ArrayColumnTypes valueTypes = new ArrayColumnTypes();
                    final SumLongGroupByFunction sumFn = new SumLongGroupByFunction(LongColumn.newInstance(2));
                    sumFn.initValueTypes(valueTypes);
                    final ObjList<GroupByFunction> groupByFunctions = new ObjList<>();
                    groupByFunctions.add(sumFn);
                    final ObjList<Function> recordFunctions = new ObjList<>();
                    recordFunctions.add(null);
                    recordFunctions.add(sumFn);
                    try (RecordCursorFactory factory = new SampleByFillNoneNotKeyedRecordCursorFactory(
                            new BytecodeAssembler(),
                            configuration,
                            unwrapBaseFactory("t"),
                            TimestampSamplerFactory.getInstance(MicrosTimestampDriver.INSTANCE, "1d", 0),
                            meta,
                            groupByFunctions,
                            recordFunctions,
                            valueTypes.getColumnCount(),
                            3,
                            ColumnType.TIMESTAMP,
                            new StrConstant("America/New_York"),
                            0,
                            nullOffsetFunction(runtimeNullOffset),
                            0,
                            nullTs,
                            0,
                            nullTs,
                            0,
                            'd'
                    )) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            assertCursorTwoPass(expectedNotKeyed, cursor, factory.getMetadata());
                        }
                    }
                }

                // 2. SampleByFillNoneRecordCursorFactory (keyed)
                {
                    final GenericRecordMetadata meta = new GenericRecordMetadata();
                    meta.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP));
                    meta.add(new TableColumnMetadata("k", ColumnType.INT));
                    meta.add(new TableColumnMetadata("s", ColumnType.LONG));
                    meta.setTimestampIndex(0);
                    final ArrayColumnTypes valueTypes = new ArrayColumnTypes();
                    valueTypes.add(ColumnType.LONG); // BUCKET_SLOT
                    final SumLongGroupByFunction sumFn = new SumLongGroupByFunction(LongColumn.newInstance(2));
                    sumFn.initValueTypes(valueTypes);
                    final ObjList<GroupByFunction> groupByFunctions = new ObjList<>();
                    groupByFunctions.add(sumFn);
                    final ArrayColumnTypes keyTypes = new ArrayColumnTypes();
                    keyTypes.add(ColumnType.INT);
                    final ListColumnFilter listColumnFilter = new ListColumnFilter();
                    listColumnFilter.add(2); // 1-based index of column k (index 1)
                    final ObjList<Function> recordFunctions = new ObjList<>();
                    recordFunctions.add(null);
                    recordFunctions.add(IntColumn.newInstance(valueTypes.getColumnCount()));
                    recordFunctions.add(sumFn);
                    try (RecordCursorFactory factory = new SampleByFillNoneRecordCursorFactory(
                            new BytecodeAssembler(),
                            configuration,
                            unwrapBaseFactory("t"),
                            meta,
                            groupByFunctions,
                            recordFunctions,
                            TimestampSamplerFactory.getInstance(MicrosTimestampDriver.INSTANCE, "1d", 0),
                            listColumnFilter,
                            keyTypes,
                            valueTypes,
                            3,
                            ColumnType.TIMESTAMP,
                            new StrConstant("America/New_York"),
                            0,
                            nullOffsetFunction(runtimeNullOffset),
                            0,
                            nullTs,
                            0,
                            nullTs,
                            0,
                            'd'
                    )) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            assertCursorTwoPass(expectedKeyed, cursor, factory.getMetadata());
                        }
                    }
                }

                // 3. SampleByFirstLastRecordCursorFactory
                {
                    final RecordCursorFactory base = unwrapBaseFactory("t");
                    final GenericRecordMetadata meta = new GenericRecordMetadata();
                    meta.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP));
                    meta.add(new TableColumnMetadata("f", ColumnType.LONG));
                    meta.add(new TableColumnMetadata("l", ColumnType.LONG));
                    meta.setTimestampIndex(0);
                    final IntList inputIndexes = new IntList();
                    inputIndexes.add(3);
                    inputIndexes.add(2);
                    inputIndexes.add(2);
                    final IntList kinds = new IntList();
                    kinds.add(SampleByFirstLastRecordCursorFactory.KEY);
                    kinds.add(SampleByFirstLastRecordCursorFactory.FIRST);
                    kinds.add(SampleByFirstLastRecordCursorFactory.LAST);
                    final IntList positions = new IntList();
                    positions.add(0);
                    positions.add(0);
                    positions.add(0);
                    final SingleSymbolFilter symbolFilter = new SingleSymbolFilter() {
                        @Override
                        public int getColumnIndex() {
                            return 0;
                        }

                        @Override
                        public int getSymbolFilterKey() {
                            return TableUtils.toIndexKey(0);
                        }
                    };
                    try (RecordCursorFactory factory = new SampleByFirstLastRecordCursorFactory(
                            configuration,
                            base,
                            TimestampSamplerFactory.getInstance(MicrosTimestampDriver.INSTANCE, "1d", 0),
                            meta,
                            inputIndexes,
                            kinds,
                            positions,
                            base.getMetadata(),
                            new StrConstant("America/New_York"),
                            0,
                            nullOffsetFunction(runtimeNullOffset),
                            0,
                            3,
                            symbolFilter,
                            16,
                            nullTs,
                            0,
                            nullTs,
                            0,
                            'd'
                    )) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            assertCursorTwoPass(expectedFirstLast, cursor, factory.getMetadata());
                        }
                    }
                }

                // 4. SampleByInterpolateRecordCursorFactory
                {
                    final GenericRecordMetadata meta = new GenericRecordMetadata();
                    meta.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP));
                    meta.add(new TableColumnMetadata("k", ColumnType.INT));
                    meta.add(new TableColumnMetadata("s", ColumnType.LONG));
                    meta.setTimestampIndex(0);
                    final ArrayColumnTypes valueTypes = new ArrayColumnTypes();
                    valueTypes.add(ColumnType.BYTE);
                    final SumLongGroupByFunction sumFn = new SumLongGroupByFunction(LongColumn.newInstance(2));
                    sumFn.initValueTypes(valueTypes);
                    final ObjList<GroupByFunction> groupByFunctions = new ObjList<>();
                    groupByFunctions.add(sumFn);
                    final ArrayColumnTypes keyTypes = new ArrayColumnTypes();
                    keyTypes.add(ColumnType.INT);
                    final ListColumnFilter listColumnFilter = new ListColumnFilter();
                    listColumnFilter.add(2); // 1-based index of column k (index 1)
                    final IntList groupByFunctionPositions = new IntList();
                    groupByFunctionPositions.add(0);
                    final ObjList<Function> recordFunctions = new ObjList<>();
                    recordFunctions.add(null);
                    recordFunctions.add(IntColumn.newInstance(valueTypes.getColumnCount()));
                    recordFunctions.add(sumFn);
                    try (RecordCursorFactory factory = new SampleByInterpolateRecordCursorFactory(
                            new BytecodeAssembler(),
                            configuration,
                            unwrapBaseFactory("t"),
                            meta,
                            groupByFunctions,
                            recordFunctions,
                            TimestampSamplerFactory.getInstance(MicrosTimestampDriver.INSTANCE, "1d", 0),
                            'd',
                            listColumnFilter,
                            keyTypes,
                            valueTypes,
                            new EntityColumnFilter(),
                            groupByFunctionPositions,
                            3,
                            ColumnType.TIMESTAMP,
                            new StrConstant("America/New_York"),
                            0,
                            nullOffsetFunction(runtimeNullOffset),
                            0,
                            nullTs,
                            nullTs
                    )) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            assertCursorTwoPass(expectedInterpolate, cursor, factory.getMetadata());
                        }
                    }
                }
            }
        }));
    }

    @Test
    public void testOffsetInsideTransitionWindow() throws Exception {
        final String[][] cases = {
                {"Europe/Berlin", "02:30", "1d", """
                    ts\tc\ts
                    2026-03-06T01:30:00.000000Z\t15\t120
                    2026-03-07T01:30:00.000000Z\t48\t1896
                    2026-03-08T01:30:00.000000Z\t48\t4200
                    2026-03-09T01:30:00.000000Z\t9\t1044
                    2026-03-27T01:30:00.000000Z\t27\t3618
                    2026-03-28T01:30:00.000000Z\t47\t8037
                    2026-03-29T01:00:00.000000Z\t46\t10005
                    2026-04-03T00:30:00.000000Z\t37\t9583
                    2026-04-04T00:30:00.000000Z\t48\t14472
                    2026-04-05T00:30:00.000000Z\t35\t12005
                    2026-10-02T00:30:00.000000Z\t37\t14023
                    2026-10-03T00:30:00.000000Z\t48\t20232
                    2026-10-04T00:30:00.000000Z\t35\t16205
                    2026-10-23T00:30:00.000000Z\t25\t12325
                    2026-10-24T00:30:00.000000Z\t48\t25416
                    2026-10-25T00:30:00.000000Z\t47\t27119
                    2026-10-30T01:30:00.000000Z\t15\t9120
                    2026-10-31T01:30:00.000000Z\t48\t30696
                    2026-11-01T01:30:00.000000Z\t48\t33000
                    2026-11-02T01:30:00.000000Z\t9\t6444
                    """},
                {"Europe/Berlin", "02:00", "1d", """
                    ts\tc\ts
                    2026-03-06T01:00:00.000000Z\t14\t105
                    2026-03-07T01:00:00.000000Z\t48\t1848
                    2026-03-08T01:00:00.000000Z\t48\t4152
                    2026-03-09T01:00:00.000000Z\t10\t1155
                    2026-03-27T01:00:00.000000Z\t26\t3471
                    2026-03-28T01:00:00.000000Z\t48\t8184
                    2026-03-29T01:00:00.000000Z\t46\t10005
                    2026-04-03T00:00:00.000000Z\t36\t9306
                    2026-04-04T00:00:00.000000Z\t48\t14424
                    2026-04-05T00:00:00.000000Z\t36\t12330
                    2026-10-02T00:00:00.000000Z\t36\t13626
                    2026-10-03T00:00:00.000000Z\t48\t20184
                    2026-10-04T00:00:00.000000Z\t36\t16650
                    2026-10-23T00:00:00.000000Z\t24\t11820
                    2026-10-24T00:00:00.000000Z\t48\t25368
                    2026-10-25T00:00:00.000000Z\t48\t27672
                    2026-10-30T01:00:00.000000Z\t14\t8505
                    2026-10-31T01:00:00.000000Z\t48\t30648
                    2026-11-01T01:00:00.000000Z\t48\t32952
                    2026-11-02T01:00:00.000000Z\t10\t7155
                    """},
                {"America/New_York", "01:30", "1d", """
                    ts\tc\ts
                    2026-03-06T06:30:00.000000Z\t25\t325
                    2026-03-07T06:30:00.000000Z\t48\t2376
                    2026-03-08T06:30:00.000000Z\t46\t4439
                    2026-03-09T05:30:00.000000Z\t1\t120
                    2026-03-27T05:30:00.000000Z\t35\t4830
                    2026-03-28T05:30:00.000000Z\t48\t8616
                    2026-03-29T05:30:00.000000Z\t37\t8214
                    2026-04-03T05:30:00.000000Z\t47\t12408
                    2026-04-04T05:30:00.000000Z\t48\t14952
                    2026-04-05T05:30:00.000000Z\t25\t8700
                    2026-10-02T05:30:00.000000Z\t47\t18048
                    2026-10-03T05:30:00.000000Z\t48\t20712
                    2026-10-04T05:30:00.000000Z\t25\t11700
                    2026-10-23T05:30:00.000000Z\t35\t17430
                    2026-10-24T05:30:00.000000Z\t48\t25896
                    2026-10-25T05:30:00.000000Z\t37\t21534
                    2026-10-30T05:30:00.000000Z\t23\t14076
                    2026-10-31T05:30:00.000000Z\t48\t31080
                    2026-11-01T05:30:00.000000Z\t49\t34104
                    """},
                {"America/New_York", "02:30", "1d", """
                    ts\tc\ts
                    2026-03-06T07:30:00.000000Z\t27\t378
                    2026-03-07T07:30:00.000000Z\t47\t2397
                    2026-03-08T07:00:00.000000Z\t46\t4485
                    2026-03-27T06:30:00.000000Z\t37\t5143
                    2026-03-28T06:30:00.000000Z\t48\t8712
                    2026-03-29T06:30:00.000000Z\t35\t7805
                    2026-04-02T06:30:00.000000Z\t1\t241
                    2026-04-03T06:30:00.000000Z\t48\t12744
                    2026-04-04T06:30:00.000000Z\t48\t15048
                    2026-04-05T06:30:00.000000Z\t23\t8027
                    2026-10-01T06:30:00.000000Z\t1\t361
                    2026-10-02T06:30:00.000000Z\t48\t18504
                    2026-10-03T06:30:00.000000Z\t48\t20808
                    2026-10-04T06:30:00.000000Z\t23\t10787
                    2026-10-23T06:30:00.000000Z\t37\t18463
                    2026-10-24T06:30:00.000000Z\t48\t25992
                    2026-10-25T06:30:00.000000Z\t35\t20405
                    2026-10-30T06:30:00.000000Z\t25\t15325
                    2026-10-31T06:30:00.000000Z\t50\t32525
                    2026-11-01T07:30:00.000000Z\t45\t31410
                    """},
                {"Australia/Sydney", "02:30", "1d", """
                    ts\tc\ts
                    2026-03-06T15:30:00.000000Z\t43\t946
                    2026-03-07T15:30:00.000000Z\t48\t3240
                    2026-03-08T15:30:00.000000Z\t29\t3074
                    2026-03-26T15:30:00.000000Z\t7\t868
                    2026-03-27T15:30:00.000000Z\t48\t7272
                    2026-03-28T15:30:00.000000Z\t48\t9576
                    2026-03-29T15:30:00.000000Z\t17\t3944
                    2026-04-02T15:30:00.000000Z\t19\t4750
                    2026-04-03T15:30:00.000000Z\t48\t13608
                    2026-04-04T15:30:00.000000Z\t50\t16625
                    2026-04-05T16:30:00.000000Z\t3\t1077
                    2026-10-01T16:30:00.000000Z\t21\t7791
                    2026-10-02T16:30:00.000000Z\t47\t19035
                    2026-10-03T16:00:00.000000Z\t47\t21244
                    2026-10-04T15:30:00.000000Z\t5\t2390
                    2026-10-22T15:30:00.000000Z\t7\t3388
                    2026-10-23T15:30:00.000000Z\t48\t24552
                    2026-10-24T15:30:00.000000Z\t48\t26856
                    2026-10-25T15:30:00.000000Z\t17\t10064
                    2026-10-30T15:30:00.000000Z\t43\t26746
                    2026-10-31T15:30:00.000000Z\t48\t32040
                    2026-11-01T15:30:00.000000Z\t29\t20474
                    """},
                {"Europe/Berlin", "02:30", "2d", """
                    ts\tc\ts
                    2026-03-06T01:30:00.000000Z\t63\t2016
                    2026-03-08T01:30:00.000000Z\t57\t5244
                    2026-03-26T01:30:00.000000Z\t27\t3618
                    2026-03-28T01:30:00.000000Z\t93\t18042
                    2026-04-03T00:30:00.000000Z\t85\t24055
                    2026-04-05T00:30:00.000000Z\t35\t12005
                    2026-10-02T00:30:00.000000Z\t85\t34255
                    2026-10-04T00:30:00.000000Z\t35\t16205
                    2026-10-22T00:30:00.000000Z\t25\t12325
                    2026-10-24T00:30:00.000000Z\t95\t52535
                    2026-10-30T01:30:00.000000Z\t63\t39816
                    2026-11-01T01:30:00.000000Z\t57\t39444
                    """},
                {"Europe/Berlin", "02:30", "1M", """
                    ts\tc\ts
                    2026-03-01T01:30:00.000000Z\t240\t28920
                    2026-04-01T00:30:00.000000Z\t120\t36060
                    2026-10-01T00:30:00.000000Z\t303\t155136
                    2026-11-01T01:30:00.000000Z\t57\t39444
                    """},
        };
        assertMemoryLeak(() -> {
            final String[] types = {"TIMESTAMP", "TIMESTAMP_NS"};
            final String[] zones = {"Europe/Berlin", "America/New_York", "Australia/Sydney"};
            final String[] offsets = {"01:30", "02:00", "02:30"};
            final String[] strides = {"1d", "2d", "1M"};
            for (int t = 0; t < types.length; t++) {
                final String type = types[t];
                createTable(type);
                for (String[] c : cases) {
                    final String zone = c[0];
                    final String offset = c[1];
                    final String stride = c[2];
                    final String grid = " ALIGN TO CALENDAR TIME ZONE '" + zone + "' WITH OFFSET '" + offset + "'";
                    final String expected = "TIMESTAMP_NS".equals(type) ? c[3].replace(".000000Z", ".000000000Z") : c[3];
                    assertQuery("SELECT ts, count() c, sum(x) s FROM gx SAMPLE BY " + stride + grid)
                            .noLeakCheck()
                            .timestamp("ts")
                            .inferRandomAccess()
                            .sizeMayVary()
                            .returns(expected);
                    assertQuery("SELECT timestamp_floor_utc('" + stride + "', ts, null, '" + offset + "', '" + zone + "') ts, count() c, sum(x) s FROM gx ORDER BY ts")
                            .noLeakCheck()
                            .inferTimestamp()
                            .inferRandomAccess()
                            .sizeMayVary()
                            .returns(expected);
                    assertQuery("SELECT c, s FROM (SELECT k, count() c, sum(x) s FROM (SELECT timestamp_floor('" + stride + "', ts, null, '" + offset + "', '" + zone + "') k, x FROM gx) ORDER BY k)")
                            .noLeakCheck()
                            .inferRandomAccess()
                            .sizeMayVary()
                            .returns(expected.replaceAll("(?m)^[^\\t\\n]*\\t", ""));
                    assertSourcesAgree(stride, grid);
                }
                for (int z = 0; z < zones.length; z++) {
                    for (int o = 0; o < offsets.length; o++) {
                        final String offset = offsets[o];
                        final String stride = strides[(z + (t + 1) * o) % strides.length];
                        final String grid = " ALIGN TO CALENDAR TIME ZONE '" + zones[z] + "'";
                        assertSourcesAgree(stride, grid + " WITH OFFSET '" + offset + "'");
                        printSql("SELECT ts, min(x) f, max(x) l FROM gx WHERE sym = 'a' SAMPLE BY " + stride + grid + " WITH OFFSET '" + offset + "'");
                        assertQuery("SELECT ts, first(x) f, last(x) l FROM gx WHERE sym = 'a' SAMPLE BY " + stride
                                + " FROM dateadd('d', 0, '2026-01-01T" + offset + "'::TIMESTAMP)" + grid)
                                .noLeakCheck()
                                .timestamp("ts")
                                .inferRandomAccess()
                                .sizeMayVary()
                                .withPlanContaining("SampleByFirstLast")
                                .withBatchPlanContaining("Sample By", "Frame Scan", "align: calendar", "filter: sym = 'a'")
                                .returns(sink.toString());
                    }
                }
                execute("DROP TABLE gx");
            }
        });
    }

    private static Function nullOffsetFunction(boolean runtimeNull) {
        if (!runtimeNull) {
            return StrConstant.NULL;
        }
        return new StrFunction() {
            @Override
            public CharSequence getStrA(Record rec) {
                return null;
            }

            @Override
            public CharSequence getStrB(Record rec) {
                return null;
            }

            @Override
            public boolean isRuntimeConstant() {
                return true;
            }
        };
    }

    private static RecordCursorFactory unwrapBaseFactory(String tableName) throws Exception {
        final RecordCursorFactory factory = select("SELECT * FROM " + tableName);
        return factory instanceof QueryProgress ? ((QueryProgress) factory).getBaseFactory() : factory;
    }

    private static void createTable(String type) throws Exception {
        execute("CREATE TABLE gx (sym SYMBOL INDEX, x LONG, ts " + type + ") TIMESTAMP(ts) PARTITION BY DAY");
        for (int i = 0; i < WINDOWS.length; i++) {
            execute("INSERT INTO gx SELECT CASE WHEN x % 2 = 0 THEN 'b' ELSE 'a' END, x + " + i * 120
                    + ", timestamp_sequence('" + WINDOWS[i] + "', 1_800_000_000L) FROM long_sequence(120)");
        }
    }

    // Every source spelling and FILL mode buckets like the table without FILL; LINEAR fills the same buckets.
    private void assertSourcesAgree(String stride, String grid) throws Exception {
        final String[] keyLists = {"", "sym, "};
        final String[] fills = {"", " FILL(NULL)", " FILL(PREV)", " FILL(0)", " FILL(LINEAR)"};
        for (int k = 0; k < keyLists.length; k++) {
            final String keys = keyLists[k];
            final String order = keys.isEmpty() ? "" : " ORDER BY ts, sym";
            for (int f = 0; f < fills.length; f++) {
                final String fill = fills[f];
                final String projection = "SELECT ts, " + keys + "count() c, sum(x) s FROM ";
                final String tail = " SAMPLE BY " + stride + fill + grid + ")" + order;
                printSql("SELECT * FROM (" + projection + "gx" + tail);
                final String expected = sink.toString();
                final String sql = (k + f) % 2 == 0
                        ? "SELECT * FROM (" + projection + "(SELECT * FROM gx WHERE x > 0) TIMESTAMP(ts)" + tail
                        : "WITH q AS (SELECT * FROM gx WHERE x > 0) SELECT * FROM (" + projection + "q" + tail;
                assertQuery(sql).noLeakCheck().inferTimestamp().inferRandomAccess().sizeMayVary().returns(expected);
                if (keys.isEmpty() && fill.equals(" FILL(NULL)")) {
                    printSql("SELECT * FROM (" + projection + "gx SAMPLE BY " + stride + " FILL(LINEAR)" + grid + ")");
                    Assert.assertEquals(grid, expected.replaceAll("\\t[^\\n]*", ""), sink.toString().replaceAll("\\t[^\\n]*", ""));
                }
            }
        }
    }
}
