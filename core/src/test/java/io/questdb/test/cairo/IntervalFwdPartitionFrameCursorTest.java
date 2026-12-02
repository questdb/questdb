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

package io.questdb.test.cairo;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoConfigurationWrapper;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IntervalFwdPartitionFrameCursor;
import io.questdb.cairo.IntervalPartitionFrameCursorFactory;
import io.questdb.cairo.ParquetMetaFileReader;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TimestampFinder;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.PartitionFrame;
import io.questdb.cairo.sql.PartitionFrameCursor;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RowCursor;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.griffin.engine.table.parquet.RowGroupBuffers;
import io.questdb.griffin.model.RuntimeIntervalModel;
import io.questdb.griffin.model.RuntimeIntrinsicIntervalModel;
import io.questdb.std.Chars;
import io.questdb.std.DirectIntList;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.Misc;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.TestTimestampType;
import io.questdb.test.cutlass.text.SqlExecutionContextStub;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.util.Arrays;
import java.util.Collection;

import static io.questdb.cairo.sql.PartitionFrameCursorFactory.ORDER_ASC;
import static io.questdb.cairo.sql.PartitionFrameCursorFactory.ORDER_DESC;

@RunWith(Parameterized.class)
public class IntervalFwdPartitionFrameCursorTest extends AbstractCairoTest {
    private final boolean convertToParquet;
    private final LongList intervals = new LongList();
    private final TestTimestampType timestampType;

    public IntervalFwdPartitionFrameCursorTest(boolean convertToParquet, TestTimestampType timestampType) {
        this.convertToParquet = convertToParquet;
        this.timestampType = timestampType;
    }

    @Parameterized.Parameters(name = "parquet={0},timestampType={1}")
    public static Collection<Object[]> data() {
        return Arrays.asList(new Object[][]{
                {true, TestTimestampType.MICRO},
                {true, TestTimestampType.NANO},
                {false, TestTimestampType.MICRO},
                {false, TestTimestampType.NANO},
        });
    }

    @Override
    public void setUp() {
        Rnd rnd = TestUtils.generateRandom(LOG);
        setProperty(PropertyKey.CAIRO_DEFAULT_SYMBOL_INDEX_TYPE, TestUtils.randomSymbolIndexTypeName(rnd));
        super.setUp();
    }

    @Test
    public void testAllIntervalsAfterTableByDay() throws Exception {
        // day partition
        // two hour interval between timestamps
        long increment = timestampType.getDriver().fromHours(2);
        // 3 days
        int N = 36;

        // single interval spanning all the table
        intervals.clear();
        intervals.add(timestampType.getDriver().parseFloorLiteral("1979-01-01T00:00:00.000Z"));
        intervals.add(timestampType.getDriver().parseFloorLiteral("1979-01-06T00:00:00.000Z"));
        //
        intervals.add(timestampType.getDriver().parseFloorLiteral("1979-01-06T00:00:01.000Z"));
        intervals.add(timestampType.getDriver().parseFloorLiteral("1979-01-06T14:00:01.000Z"));
        //
        intervals.add(timestampType.getDriver().parseFloorLiteral("1979-01-08T00:00:00.000Z"));
        intervals.add(timestampType.getDriver().parseFloorLiteral("1979-01-09T00:00:00.000Z"));

        testIntervals(PartitionBy.DAY, increment, N, "", 0);
    }

    @Test
    public void testAllIntervalsAfterTableByNone() throws Exception {
        Assume.assumeFalse(convertToParquet);

        // day partition
        // two hour interval between timestamps
        long increment = timestampType.getDriver().fromHours(2);
        // 3 days
        int N = 36;

        // single interval spanning all the table
        intervals.clear();
        intervals.add(timestampType.getDriver().parseFloorLiteral("1979-01-01T00:00:00.000Z"));
        intervals.add(timestampType.getDriver().parseFloorLiteral("1979-01-06T00:00:00.000Z"));
        //
        intervals.add(timestampType.getDriver().parseFloorLiteral("1979-01-06T00:00:01.000Z"));
        intervals.add(timestampType.getDriver().parseFloorLiteral("1979-01-06T14:00:01.000Z"));
        //
        intervals.add(timestampType.getDriver().parseFloorLiteral("1979-01-08T00:00:00.000Z"));
        intervals.add(timestampType.getDriver().parseFloorLiteral("1979-01-09T00:00:00.000Z"));

        testIntervals(PartitionBy.NONE, increment, N, "", 0);
    }

    @Test
    public void testAllIntervalsBeforeTableByDay() throws Exception {
        // day partition
        // two hour interval between timestamps
        long increment = timestampType.getDriver().fromHours(2);
        // 3 days
        int N = 36;

        // single interval spanning all the table
        intervals.clear();
        intervals.add(timestampType.getDriver().parseFloorLiteral("1979-01-01T00:00:00.000Z"));
        intervals.add(timestampType.getDriver().parseFloorLiteral("1979-01-06T00:00:00.000Z"));
        //
        intervals.add(timestampType.getDriver().parseFloorLiteral("1979-01-06T00:00:01.000Z"));
        intervals.add(timestampType.getDriver().parseFloorLiteral("1979-01-06T14:00:01.000Z"));
        //
        intervals.add(timestampType.getDriver().parseFloorLiteral("1979-01-08T00:00:00.000Z"));
        intervals.add(timestampType.getDriver().parseFloorLiteral("1979-01-09T00:00:00.000Z"));

        testIntervals(PartitionBy.DAY, increment, N, "", 0);
    }

    @Test
    public void testAllIntervalsBeforeTableByNone() throws Exception {
        Assume.assumeFalse(convertToParquet);

        // day partition
        // two hour interval between timestamps
        long increment = timestampType.getDriver().fromHours(2);
        // 3 days
        int N = 36;

        // single interval spanning all the table
        intervals.clear();
        intervals.add(timestampType.getDriver().parseFloorLiteral("1979-01-01T00:00:00.000Z"));
        intervals.add(timestampType.getDriver().parseFloorLiteral("1979-01-06T00:00:00.000Z"));
        //
        intervals.add(timestampType.getDriver().parseFloorLiteral("1979-01-06T00:00:01.000Z"));
        intervals.add(timestampType.getDriver().parseFloorLiteral("1979-01-06T14:00:01.000Z"));
        //
        intervals.add(timestampType.getDriver().parseFloorLiteral("1979-01-08T00:00:00.000Z"));
        intervals.add(timestampType.getDriver().parseFloorLiteral("1979-01-09T00:00:00.000Z"));

        testIntervals(PartitionBy.NONE, increment, N, "", 0);
    }

    @Test
    public void testByNone() throws Exception {
        Assume.assumeFalse(convertToParquet);

        // day partition
        // two hour interval between timestamps
        long increment = timestampType.getDriver().fromHours(2);
        // 3 days
        int N = 36;

        intervals.clear();
        // exact date match
        intervals.add(timestampType.getDriver().parseFloorLiteral("1980-01-02T18:00:00.000Z"));
        intervals.add(timestampType.getDriver().parseFloorLiteral("1980-01-02T20:00:00.000Z"));
        //
        intervals.add(timestampType.getDriver().parseFloorLiteral("1980-01-02T22:30:00.000Z"));
        intervals.add(timestampType.getDriver().parseFloorLiteral("1980-01-02T22:35:00.000Z"));

        intervals.add(timestampType.getDriver().parseFloorLiteral("1983-01-05T12:30:00.000Z"));
        intervals.add(timestampType.getDriver().parseFloorLiteral("1983-01-05T14:35:00.000Z"));

        final String expected = replaceTimestampSuffix1("""
                1980-01-02T18:00:00.000000Z
                1980-01-02T20:00:00.000000Z
                1983-01-05T14:00:00.000000Z
                """, timestampType.getTypeName());

        testIntervals(PartitionBy.NONE, increment, N, expected, 3);
    }

    @Test
    public void testClose() throws Exception {
        Assume.assumeFalse(convertToParquet);
        assertMemoryLeak(() -> {
            TableModel model = new TableModel(configuration, "x", PartitionBy.NONE).
                    col("a", ColumnType.INT).
                    col("b", ColumnType.INT).
                    timestamp(timestampType.getTimestampType());
            AbstractCairoTest.create(model);

            TableReader reader = newOffPoolReader(configuration, "x");
            IntervalFwdPartitionFrameCursor cursor = new IntervalFwdPartitionFrameCursor(
                    configuration,
                    new RuntimeIntervalModel(
                            ColumnType.getTimestampDriver(reader.getMetadata().getTimestampType()),
                            reader.getPartitionedBy(),
                            intervals
                    ),
                    reader.getMetadata().getTimestampIndex()
            );
            cursor.of(reader, null);
            cursor.close();
            Assert.assertFalse(reader.isOpen());
            cursor.close();
            Assert.assertFalse(reader.isOpen());
        });
    }

    @Test
    public void testCloseParquetBorrowerBeforeReader() throws Exception {
        Assume.assumeTrue(convertToParquet);
        assertMemoryLeak(() -> {
            createParquetIntervalTable();

            DecoderCloseOrder closeOrder = new DecoderCloseOrder();
            CairoConfiguration trackingConfiguration = new CairoConfigurationWrapper(configuration) {
                @Override
                public ParquetPartitionDecoder newParquetPartitionDecoder() {
                    return new CloseOrderTrackingParquetPartitionDecoder(closeOrder);
                }
            };

            TableReader reader = newOffPoolReader(trackingConfiguration, "x");
            IntervalFwdPartitionFrameCursor cursor = new IntervalFwdPartitionFrameCursor(
                    trackingConfiguration,
                    new RuntimeIntervalModel(
                            ColumnType.getTimestampDriver(reader.getMetadata().getTimestampType()),
                            reader.getPartitionedBy(),
                            intervals
                    ),
                    reader.getMetadata().getTimestampIndex()
            );
            try {
                cursor.of(reader, null);
                Assert.assertNotNull(cursor.next());
            } finally {
                cursor.close();
            }

            Assert.assertTrue("the interval finder must create a shallow parquet decoder", closeOrder.borrowerCreated);
            Assert.assertFalse(
                    "the reader must not destroy the owner while the shallow decoder is alive",
                    closeOrder.ownerClosedWithBorrowerOpen
            );
            Assert.assertFalse(reader.isOpen());
        });
    }

    @Test
    public void testFactoryActivatesUnprojectedTimestampBackward() throws Exception {
        assertFactoryActivatesUnprojectedTimestamp(ORDER_DESC);
    }

    @Test
    public void testFactoryActivatesUnprojectedTimestampForward() throws Exception {
        assertFactoryActivatesUnprojectedTimestamp(ORDER_ASC);
    }

    @Test
    public void testParquetIntervalFinderHonorsQueryMemoryLimit() throws Exception {
        Assume.assumeTrue(convertToParquet);
        assertMemoryLeak(() -> {
            createParquetIntervalTable();
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1L);

            MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(
                    sqlExecutionContext.getSecurityContext(),
                    42L,
                    MemoryTrackerWorkload.QUERY
            );
            sqlExecutionContext.setMemoryTracker(tracker);
            TableReader reader = newOffPoolReader(configuration, "x");
            IntervalFwdPartitionFrameCursor cursor = new IntervalFwdPartitionFrameCursor(
                    configuration,
                    new RuntimeIntervalModel(
                            ColumnType.getTimestampDriver(reader.getMetadata().getTimestampType()),
                            reader.getPartitionedBy(),
                            intervals
                    ),
                    reader.getMetadata().getTimestampIndex()
            );
            try {
                cursor.of(reader, sqlExecutionContext);
                try {
                    cursor.next();
                    Assert.fail("expected the parquet interval decode to exceed the query memory limit");
                } catch (CairoException e) {
                    Assert.assertTrue("expected isOutOfMemory(), got: " + e.getFlyweightMessage(), e.isOutOfMemory());
                    TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                }
            } finally {
                cursor.close();
                sqlExecutionContext.setMemoryTracker(null);
                tracker.close();
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
            }
        });
    }

    @Test
    public void testDuplicateTimestamps() throws Exception {
        Assume.assumeFalse(convertToParquet);

        int N = 10;

        intervals.clear();
        // Assume testIntervals will insert rows 3 years after 1980-01-01,
        intervals.add(timestampType.getDriver().parseFloorLiteral("1983-01-01T00:00:00.000Z"));
        intervals.add(timestampType.getDriver().parseFloorLiteral("1983-01-02T00:00:00.000Z"));

        sink.clear();
        sink.repeat("1983-01-01T00:00:00.000000Z\n", N);

        testIntervals(PartitionBy.NONE, 0, N, sink, N);
    }

    @Test
    public void testExactMatch() throws Exception {
        // day partition
        // two hour interval between timestamps
        long increment = timestampType.getDriver().fromHours(2);
        // 3 days
        int N = 36;

        intervals.clear();
        // exact date match
        intervals.add(timestampType.getDriver().parseFloorLiteral("1980-01-02T22:00:00.000Z"));
        intervals.add(timestampType.getDriver().parseFloorLiteral("1980-01-02T22:00:00.000Z"));
        // this one falls through cracks
        intervals.add(timestampType.getDriver().parseFloorLiteral("1980-01-02T22:30:00.000Z"));
        intervals.add(timestampType.getDriver().parseFloorLiteral("1980-01-02T22:35:00.000Z"));

        final String expected = replaceTimestampSuffix1("1980-01-02T22:00:00.000000Z\n", timestampType.getTypeName());

        testIntervals(PartitionBy.DAY, increment, N, expected, 1);
    }

    @Test
    public void testFallsBelow() throws Exception {
        // day partition
        // two hour interval between timestamps
        long increment = timestampType.getDriver().fromHours(2);
        // 3 days
        int N = 36;

        intervals.clear();
        // exact date match
        intervals.add(timestampType.getDriver().parseFloorLiteral("1980-01-02T18:00:00.000Z"));
        intervals.add(timestampType.getDriver().parseFloorLiteral("1980-01-02T20:00:00.000Z"));

        // interval falls below active partition
        // previous interval must not be on the edge of partition
        intervals.add(timestampType.getDriver().parseFloorLiteral("1980-01-02T22:30:00.000Z"));
        intervals.add(timestampType.getDriver().parseFloorLiteral("1980-01-02T22:35:00.000Z"));

        intervals.add(timestampType.getDriver().parseFloorLiteral("1983-01-05T12:30:00.000Z"));
        intervals.add(timestampType.getDriver().parseFloorLiteral("1983-01-05T14:35:00.000Z"));

        final String expected = replaceTimestampSuffix1("""
                1980-01-02T18:00:00.000000Z
                1980-01-02T20:00:00.000000Z
                1983-01-05T14:00:00.000000Z
                """, timestampType.getTypeName());

        testIntervals(PartitionBy.DAY, increment, N, expected, 3);
    }

    @Test
    public void testIntervalCursorNoTimestamp() throws Exception {
        Assume.assumeFalse(convertToParquet && ColumnType.isTimestampNano(timestampType.getTimestampType()));
        TestUtils.assertMemoryLeak(() -> {
            TableModel model = new TableModel(configuration, "x", PartitionBy.DAY).
                    col("a", ColumnType.SYMBOL).indexed(true, 4).
                    col("b", ColumnType.SYMBOL).indexed(true, 4);
            AbstractCairoTest.create(model);
        });
    }

    @Test
    public void testIntervalSpansPartitions() throws Exception {
        // day partition
        // two hour interval between timestamps
        long increment = timestampType.getDriver().fromHours(2);
        // 3 days
        int N = 36;

        intervals.clear();
        intervals.add(timestampType.getDriver().parseFloorLiteral("1980-01-03T23:59:59.000Z"));
        intervals.add(timestampType.getDriver().parseFloorLiteral("1983-01-04T15:00:00.002Z"));

        final String expected = replaceTimestampSuffix1("""
                1983-01-04T00:00:00.000000Z
                1983-01-04T02:00:00.000000Z
                1983-01-04T04:00:00.000000Z
                1983-01-04T06:00:00.000000Z
                1983-01-04T08:00:00.000000Z
                1983-01-04T10:00:00.000000Z
                1983-01-04T12:00:00.000000Z
                1983-01-04T14:00:00.000000Z
                """, timestampType.getTypeName());

        testIntervals(PartitionBy.DAY, increment, N, expected, 8);
    }

    @Test
    public void testNegativeReloadByDay() throws Exception {
        // day partition
        // two hour interval between timestamps
        long increment = timestampType.getDriver().fromHours(2);
        // 3 days
        int N = 36;

        intervals.clear();
        intervals.add(timestampType.getDriver().parseFloorLiteral("1980-01-02T01:00:00.000Z"));
        intervals.add(timestampType.getDriver().parseFloorLiteral("1980-01-02T16:00:00.000Z"));
        //
        intervals.add(timestampType.getDriver().parseFloorLiteral("1980-01-02T21:00:00.000Z"));
        intervals.add(timestampType.getDriver().parseFloorLiteral("1980-01-02T22:00:00.000Z"));
        //
        intervals.add(timestampType.getDriver().parseFloorLiteral("1980-01-03T11:00:00.000Z"));
        intervals.add(timestampType.getDriver().parseFloorLiteral("1980-01-03T14:00:00.000Z"));

        final String expected1 = replaceTimestampSuffix1("""
                1980-01-02T02:00:00.000000Z
                1980-01-02T04:00:00.000000Z
                1980-01-02T06:00:00.000000Z
                1980-01-02T08:00:00.000000Z
                1980-01-02T10:00:00.000000Z
                1980-01-02T12:00:00.000000Z
                1980-01-02T14:00:00.000000Z
                1980-01-02T16:00:00.000000Z
                1980-01-02T22:00:00.000000Z
                1980-01-03T12:00:00.000000Z
                1980-01-03T14:00:00.000000Z
                """, timestampType.getTypeName());

        testReload(increment, intervals, N, expected1);
    }

    @Test
    public void testOverlappingIntervals() throws Exception {
        // Each row must stay in one frame when the interval list is unsorted or overlaps. On
        // 2020-01-01 two unsorted intervals share 02:00, which three rows hold across a row group
        // boundary. On 2020-01-02 the later interval starts inside the earlier one.
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 3);
            AbstractCairoTest.create(new TableModel(configuration, "x", PartitionBy.DAY)
                    .timestamp(timestampType.getTimestampType()));
            final long start = timestampType.getDriver().parseFloorLiteral("2020-01-01T00:00");
            final long hour = timestampType.getDriver().fromHours(1);
            final long day = timestampType.getDriver().fromDays(1);
            try (TableWriter writer = newOffPoolWriter(configuration, "x")) {
                for (int h : new int[]{0, 1, 2, 2, 2, 3, 4, 5}) {
                    writer.newRow(start + h * hour).append();
                }
                for (int h = 0; h < 6; h++) {
                    writer.newRow(start + day + h * hour).append();
                }
                writer.newRow(start + 2 * day).append();
                writer.commit();
            }
            if (convertToParquet) {
                execute("ALTER TABLE x CONVERT PARTITION TO PARQUET WHERE timestamp >= 0");
            }
            intervals.add(start + 2 * hour, start + 4 * hour + hour / 2);
            intervals.add(start + hour, start + 2 * hour);
            intervals.add(start + day + hour, start + day + 4 * hour + hour / 2);
            intervals.add(start + day + 3 * hour, start + day + 6 * hour);

            try (
                    TableReader reader = newOffPoolReader(configuration, "x");
                    IntervalFwdPartitionFrameCursor cursor = new IntervalFwdPartitionFrameCursor(
                            configuration,
                            new RuntimeIntervalModel(timestampType.getDriver(), reader.getPartitionedBy(), intervals),
                            reader.getMetadata().getTimestampIndex()
                    )
            ) {
                cursor.of(reader, null);
                for (int pass = 0; pass < 2; pass++) {
                    // 2020-01-01 01:00..04:00 and 2020-01-02 01:00..05:00, each row once
                    final RecordCursor.Counter counter = new RecordCursor.Counter();
                    cursor.calculateSize(counter);
                    Assert.assertEquals(11, counter.get());
                    assertFrameRows(cursor.next(), 1, 7);
                    assertFrameRows(cursor.next(), 1, 6);
                    Assert.assertNull(cursor.next());
                    cursor.toTop();
                }
            }
        });
    }

    @Test
    public void testPartitionCull() throws Exception {
        // day partition
        // two hour interval between timestamps
        long increment = timestampType.getDriver().fromHours(2);
        // 3 days
        int N = 36;

        // single interval spanning all the table
        intervals.clear();
        intervals.add(timestampType.getDriver().parseFloorLiteral("1980-01-02T01:00:00.000Z"));
        intervals.add(timestampType.getDriver().parseFloorLiteral("1980-01-02T16:00:00.000Z"));
        //
        intervals.add(timestampType.getDriver().parseFloorLiteral("1980-01-02T21:00:00.000Z"));
        intervals.add(timestampType.getDriver().parseFloorLiteral("1980-01-02T22:00:00.000Z"));
        //
        intervals.add(timestampType.getDriver().parseFloorLiteral("1980-01-03T11:00:00.000Z"));
        intervals.add(timestampType.getDriver().parseFloorLiteral("1980-01-03T14:00:00.000Z"));

        final String expected = replaceTimestampSuffix1("""
                1980-01-02T02:00:00.000000Z
                1980-01-02T04:00:00.000000Z
                1980-01-02T06:00:00.000000Z
                1980-01-02T08:00:00.000000Z
                1980-01-02T10:00:00.000000Z
                1980-01-02T12:00:00.000000Z
                1980-01-02T14:00:00.000000Z
                1980-01-02T16:00:00.000000Z
                1980-01-02T22:00:00.000000Z
                1980-01-03T12:00:00.000000Z
                1980-01-03T14:00:00.000000Z
                """, timestampType.getTypeName());

        testIntervals(PartitionBy.DAY, increment, N, expected, 11);
    }

    @Test
    public void testPositiveReloadByDay() throws Exception {
        // day partition
        // two hour interval between timestamps
        long increment = timestampType.getDriver().fromHours(2);
        // 3 days
        int N = 36;

        intervals.clear();
        intervals.add(timestampType.getDriver().parseFloorLiteral("1980-01-02T01:00:00.000Z"));
        intervals.add(timestampType.getDriver().parseFloorLiteral("1980-01-02T16:00:00.000Z"));
        //
        intervals.add(timestampType.getDriver().parseFloorLiteral("1980-01-02T21:00:00.000Z"));
        intervals.add(timestampType.getDriver().parseFloorLiteral("1980-01-02T22:00:00.000Z"));
        //
        intervals.add(timestampType.getDriver().parseFloorLiteral("1983-01-05T11:00:00.000Z"));
        intervals.add(timestampType.getDriver().parseFloorLiteral("1983-01-05T14:00:00.000Z"));

        final String expected1 = replaceTimestampSuffix1("""
                1980-01-02T02:00:00.000000Z
                1980-01-02T04:00:00.000000Z
                1980-01-02T06:00:00.000000Z
                1980-01-02T08:00:00.000000Z
                1980-01-02T10:00:00.000000Z
                1980-01-02T12:00:00.000000Z
                1980-01-02T14:00:00.000000Z
                1980-01-02T16:00:00.000000Z
                1980-01-02T22:00:00.000000Z
                """, timestampType.getTypeName());

        final String expected2 = expected1 + replaceTimestampSuffix1(
                """
                        1983-01-05T12:00:00.000000Z
                        1983-01-05T14:00:00.000000Z
                        """, timestampType.getTypeName());

        testReload(PartitionBy.DAY, increment, intervals, N, expected1, expected2);
    }

    public void testReload(int partitionBy, long increment, LongList intervals, int rowCount, CharSequence expected1, CharSequence expected2) throws Exception {
        assertMemoryLeak(() -> {
            TableToken x;
            TableModel model = new TableModel(configuration, "x", partitionBy).
                    col("a", ColumnType.SYMBOL).indexed(true, 4).
                    col("b", ColumnType.SYMBOL).indexed(true, 4).
                    timestamp(timestampType.getTimestampType());
            x = AbstractCairoTest.create(model);

            final Rnd rnd = new Rnd();
            long timestamp = timestampType.getDriver().parseFloorLiteral("1980-01-01T00:00:00.000Z");

            GenericRecordMetadata metadata;

            final SqlExecutionContext executionContext = new SqlExecutionContextStub(engine);
            try (TableReader reader = engine.getReader(x)) {
                metadata = GenericRecordMetadata.copyOf(reader.getMetadata());
            }
            final TestTableReaderRecord record = new TestTableReaderRecord();
            IntList columnIndexes = new IntList();
            columnIndexes.add(0); // a
            columnIndexes.add(1); // b
            columnIndexes.add(2); // timestamp
            try (
                    final IntervalPartitionFrameCursorFactory factory = new IntervalPartitionFrameCursorFactory(x,
                            0,
                            new RuntimeIntervalModel(
                                    ColumnType.getTimestampDriver(metadata.getTimestampType()),
                                    partitionBy,
                                    intervals
                            ),
                            TestUtils.tableDescriptor(metadata),
                            ORDER_ASC,
                            null,
                            0,
                            false,
                            false
                    );
                    final PartitionFrameCursor cursor = factory.getCursor(executionContext, columnIndexes, ORDER_ASC)
            ) {
                // assert that there is nothing to start with
                record.of(cursor.getTableReader());

                assertEqualTimestamps("", record, cursor);

                try (TableWriter writer = newOffPoolWriter(configuration, "x")) {
                    for (int i = 0; i < rowCount; i++) {
                        TableWriter.Row row = writer.newRow(timestamp);
                        row.putSym(0, rnd.nextChars(4));
                        row.putSym(1, rnd.nextChars(4));
                        row.append();
                        timestamp += increment;
                    }
                    writer.commit();

                    Assert.assertTrue(cursor.reload());
                    assertEqualTimestamps(expected1, record, cursor);

                    timestamp = timestampType.getDriver().addYears(timestamp, 3);

                    for (int i = 0; i < rowCount; i++) {
                        TableWriter.Row row = writer.newRow(timestamp);
                        row.putSym(0, rnd.nextChars(4));
                        row.putSym(1, rnd.nextChars(4));
                        row.append();
                        timestamp += increment;
                    }
                    writer.commit();

                    Assert.assertTrue(cursor.reload());
                    if (expected2 != null) {
                        assertEqualTimestamps(expected2, record, cursor);
                    } else {
                        assertEqualTimestamps(expected1, record, cursor);
                    }

                    Assert.assertFalse(cursor.reload());
                }

                if (convertToParquet) {
                    execute("alter table x convert partition to parquet where timestamp >= 0;");
                }

                try (TableWriter writer = getWriter(x)) {
                    writer.removeColumn("a");
                }

                try {
                    factory.getCursor(executionContext, new IntList(), ORDER_ASC);
                    Assert.fail();
                } catch (TableReferenceOutOfDateException ignored) {
                }
            }
        });
    }

    @Test
    public void testSearchStartsAfterInterval() throws Exception {
        // Each later interval in a partition searches from the previous interval's end, not from row 0.
        assertMemoryLeak(() -> {
            AbstractCairoTest.create(new TableModel(configuration, "x", PartitionBy.DAY)
                    .timestamp(timestampType.getTimestampType()));
            final long start = timestampType.getDriver().parseFloorLiteral("2020-01-01T00:00");
            final long hour = timestampType.getDriver().fromHours(1);
            try (TableWriter writer = newOffPoolWriter(configuration, "x")) {
                for (int h = 0; h < 10; h++) {
                    writer.newRow(start + h * hour).append();
                }
                writer.newRow(start + timestampType.getDriver().fromDays(1)).append();
                writer.commit();
            }
            if (convertToParquet) {
                execute("ALTER TABLE x CONVERT PARTITION TO PARQUET WHERE timestamp >= 0");
            }
            intervals.clear();
            intervals.add(start + hour, start + 2 * hour);
            intervals.add(start + 4 * hour, start + 5 * hour);
            intervals.add(start + 7 * hour, start + 8 * hour);

            try (
                    TableReader reader = newOffPoolReader(configuration, "x");
                    SearchRecordingCursor cursor = new SearchRecordingCursor(
                            configuration,
                            new RuntimeIntervalModel(timestampType.getDriver(), reader.getPartitionedBy(), intervals),
                            reader.getMetadata().getTimestampIndex()
                    )
            ) {
                cursor.of(reader, null);
                assertFrameRows(cursor.next(), 1, 3);
                assertFrameRows(cursor.next(), 4, 6);
                assertFrameRows(cursor.next(), 7, 9);
                Assert.assertNull(cursor.next());
                TestUtils.assertEquals("[0,3,6]", cursor.finder.searchLows.toString());
            }
        });
    }

    @Test
    public void testSingleIntervalWholeTable() throws Exception {
        // day partition
        // two hour interval between timestamps
        long increment = timestampType.getDriver().fromHours(2);
        // 3 days
        int N = 36;

        // single interval spanning all the table
        intervals.clear();
        intervals.add(timestampType.getDriver().parseFloorLiteral("1980-01-01T00:00:00.000Z"));
        intervals.add(timestampType.getDriver().parseFloorLiteral("1984-01-06T00:00:00.000Z"));

        final String expected = replaceTimestampSuffix1("""
                1980-01-01T00:00:00.000000Z
                1980-01-01T02:00:00.000000Z
                1980-01-01T04:00:00.000000Z
                1980-01-01T06:00:00.000000Z
                1980-01-01T08:00:00.000000Z
                1980-01-01T10:00:00.000000Z
                1980-01-01T12:00:00.000000Z
                1980-01-01T14:00:00.000000Z
                1980-01-01T16:00:00.000000Z
                1980-01-01T18:00:00.000000Z
                1980-01-01T20:00:00.000000Z
                1980-01-01T22:00:00.000000Z
                1980-01-02T00:00:00.000000Z
                1980-01-02T02:00:00.000000Z
                1980-01-02T04:00:00.000000Z
                1980-01-02T06:00:00.000000Z
                1980-01-02T08:00:00.000000Z
                1980-01-02T10:00:00.000000Z
                1980-01-02T12:00:00.000000Z
                1980-01-02T14:00:00.000000Z
                1980-01-02T16:00:00.000000Z
                1980-01-02T18:00:00.000000Z
                1980-01-02T20:00:00.000000Z
                1980-01-02T22:00:00.000000Z
                1980-01-03T00:00:00.000000Z
                1980-01-03T02:00:00.000000Z
                1980-01-03T04:00:00.000000Z
                1980-01-03T06:00:00.000000Z
                1980-01-03T08:00:00.000000Z
                1980-01-03T10:00:00.000000Z
                1980-01-03T12:00:00.000000Z
                1980-01-03T14:00:00.000000Z
                1980-01-03T16:00:00.000000Z
                1980-01-03T18:00:00.000000Z
                1980-01-03T20:00:00.000000Z
                1980-01-03T22:00:00.000000Z
                1983-01-04T00:00:00.000000Z
                1983-01-04T02:00:00.000000Z
                1983-01-04T04:00:00.000000Z
                1983-01-04T06:00:00.000000Z
                1983-01-04T08:00:00.000000Z
                1983-01-04T10:00:00.000000Z
                1983-01-04T12:00:00.000000Z
                1983-01-04T14:00:00.000000Z
                1983-01-04T16:00:00.000000Z
                1983-01-04T18:00:00.000000Z
                1983-01-04T20:00:00.000000Z
                1983-01-04T22:00:00.000000Z
                1983-01-05T00:00:00.000000Z
                1983-01-05T02:00:00.000000Z
                1983-01-05T04:00:00.000000Z
                1983-01-05T06:00:00.000000Z
                1983-01-05T08:00:00.000000Z
                1983-01-05T10:00:00.000000Z
                1983-01-05T12:00:00.000000Z
                1983-01-05T14:00:00.000000Z
                1983-01-05T16:00:00.000000Z
                1983-01-05T18:00:00.000000Z
                1983-01-05T20:00:00.000000Z
                1983-01-05T22:00:00.000000Z
                1983-01-06T00:00:00.000000Z
                1983-01-06T02:00:00.000000Z
                1983-01-06T04:00:00.000000Z
                1983-01-06T06:00:00.000000Z
                1983-01-06T08:00:00.000000Z
                1983-01-06T10:00:00.000000Z
                1983-01-06T12:00:00.000000Z
                1983-01-06T14:00:00.000000Z
                1983-01-06T16:00:00.000000Z
                1983-01-06T18:00:00.000000Z
                1983-01-06T20:00:00.000000Z
                1983-01-06T22:00:00.000000Z
                """, timestampType.getTypeName());

        testIntervals(PartitionBy.DAY, increment, N, expected, 72);
    }

    private static void assertFrameRows(PartitionFrame frame, long lo, long hi) {
        Assert.assertNotNull(frame);
        Assert.assertEquals(lo, frame.getRowLo());
        Assert.assertEquals(hi, frame.getRowHi());
    }

    private static void assertIndexRowsMatchSymbol(PartitionFrameCursor cursor, TestTableReaderRecord record, int columnIndex, long expectedCount) {
        // SymbolTable is table at table scope, so it will be the same for every
        // partition frame here. Get its instance outside of partition frame loop.
        StaticSymbolTable symbolTable = record.getReader().getSymbolTable(columnIndex);

        boolean allNative = true;
        long rowCount = 0;
        PartitionFrame frame;
        while ((frame = cursor.next()) != null) {
            // TODO(puzpuzpuz): port the subsequent checks to parquet
            if (frame.getPartitionFormat() != PartitionFormat.NATIVE) {
                allNative = false;
                continue;
            }

            record.jumpTo(frame.getPartitionIndex(), frame.getRowLo());
            final long limit = frame.getRowHi();
            final long low = frame.getRowLo();

            // BitmapIndex is always at partition frame scope, each table can have more than one.
            // we have to get BitmapIndexReader instance once for each frame.
            IndexReader indexReader = record.getReader().getIndexReader(frame.getPartitionIndex(), columnIndex, IndexReader.DIR_BACKWARD);

            // because out Symbol column 0 is indexed, frame has to have index.
            Assert.assertNotNull(indexReader);

            int keyCount = indexReader.getKeyCount();
            for (int i = 0; i < keyCount; i++) {
                try (RowCursor ic = indexReader.getCursor(i, low, limit - 1)) {
                    CharSequence expected = Chars.toString(symbolTable.valueOf(i - 1));
                    while (ic.hasNext()) {
                        long row = ic.next() + low;
                        record.setRecordIndex(row);
                        TestUtils.assertEquals(expected, record.getSymA(columnIndex));
                        rowCount++;
                    }
                }
            }
        }
        if (allNative) {
            Assert.assertEquals(expectedCount, rowCount);
        }
    }

    private void assertEqualTimestamps(CharSequence expected, TestTableReaderRecord record, PartitionFrameCursor cursor) {
        sink.clear();
        collectTimestamps(cursor, record);
        TestUtils.assertEquals(expected, sink);
    }

    private void assertFactoryActivatesUnprojectedTimestamp(int order) throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (k INT, unused VARCHAR, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO x VALUES
                    (1, 'a', '2024-01-01T00:00:00Z'),
                    (2, 'b', '2024-01-01T01:00:00Z'),
                    (3, 'c', '2024-01-01T02:00:00Z'),
                    (4, 'd', '2024-01-02T00:00:00Z'),
                    (5, 'e', '2024-01-02T01:00:00Z'),
                    (6, 'f', '2024-01-02T02:00:00Z')
                    """);
            if (convertToParquet) {
                execute("ALTER TABLE x CONVERT PARTITION TO PARQUET WHERE ts >= 0");
            }
            final TableToken tableToken = engine.verifyTableName("x");
            final GenericRecordMetadata metadata;
            try (TableReader reader = engine.getReader(tableToken)) {
                metadata = GenericRecordMetadata.copyOf(reader.getMetadata());
            }
            intervals.clear();
            intervals.add(timestampType.getDriver().parseFloorLiteral("2024-01-01T00:30:00Z"));
            intervals.add(timestampType.getDriver().parseFloorLiteral("2024-01-02T01:30:00Z"));
            final IntList columnIndexes = new IntList();
            columnIndexes.add(0);
            try (IntervalPartitionFrameCursorFactory factory = new IntervalPartitionFrameCursorFactory(
                    tableToken,
                    0,
                    new RuntimeIntervalModel(timestampType.getDriver(), PartitionBy.DAY, intervals),
                    TestUtils.tableDescriptor(metadata),
                    order,
                    null,
                    0,
                    false,
                    false
            )) {
                for (int open = 0; open < 2; open++) {
                    try (PartitionFrameCursor cursor = factory.getCursor(sqlExecutionContext, columnIndexes, order)) {
                        for (int pass = 0; pass < 2; pass++) {
                            for (int i = 0; i < 2; i++) {
                                final int partition = order == ORDER_ASC ? i : 1 - i;
                                final PartitionFrame frame = cursor.next();
                                Assert.assertNotNull(frame);
                                Assert.assertEquals(partition, frame.getPartitionIndex());
                                Assert.assertEquals(partition == 0 ? 1 : 0, frame.getRowLo());
                                Assert.assertEquals(partition == 0 ? 3 : 2, frame.getRowHi());
                            }
                            Assert.assertNull(cursor.next());
                            cursor.toTop();
                        }
                    }
                    Assert.assertEquals(1, columnIndexes.size());
                    Assert.assertEquals(0, columnIndexes.getQuick(0));
                }
            }
        });
    }

    private void collectTimestamps(PartitionFrameCursor cursor, TestTableReaderRecord record) {
        try (
                RowGroupBuffers parquetBuffers = new RowGroupBuffers(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                DirectIntList parquetColumns = new DirectIntList(2, MemoryTag.NATIVE_DEFAULT)
        ) {
            int timestampIndex = cursor.getTableReader().getMetadata().getTimestampIndex();
            parquetColumns.add(timestampIndex);
            parquetColumns.add(timestampType.getTimestampType());

            PartitionFrame frame;
            while ((frame = cursor.next()) != null) {
                if (frame.getPartitionFormat() == PartitionFormat.NATIVE) {
                    record.jumpTo(frame.getPartitionIndex(), frame.getRowLo());
                    long limit = frame.getRowHi();
                    long recordIndex;
                    while ((recordIndex = record.getRecordIndex()) < limit) {
                        sink.putISODate(timestampType.getDriver(), record.getDate(timestampIndex)).put('\n');
                        record.setRecordIndex(recordIndex + 1);
                    }
                    continue;
                }

                Assert.assertEquals(PartitionFormat.PARQUET, frame.getPartitionFormat());
                ParquetPartitionDecoder parquetDecoder = frame.getParquetMetaDecoder();
                Assert.assertNotNull(parquetDecoder);
                ParquetMetaFileReader parquetMetadata = parquetDecoder.metadata();
                for (int i = 0, n = parquetMetadata.getRowGroupCount(); i < n; i++) {
                    int size = (int) parquetMetadata.getRowGroupSize(i);
                    parquetDecoder.decodeRowGroup(parquetBuffers, parquetColumns, i, 0, size);
                    long addr = parquetBuffers.getChunkDataPtr(0);
                    for (long r = frame.getRowLo(); r < frame.getRowHi(); r++) {
                        sink.putISODate(timestampType.getDriver(), Unsafe.getLong(addr + r * Long.BYTES)).put('\n');
                    }
                }
            }
        }
    }

    private void createParquetIntervalTable() throws Exception {
        TableModel model = new TableModel(configuration, "x", PartitionBy.DAY)
                .col("a", ColumnType.INT)
                .timestamp(timestampType.getTimestampType());
        AbstractCairoTest.create(model);

        long firstDay = timestampType.getDriver().parseFloorLiteral("1980-01-01T00:00:00.000Z");
        try (TableWriter writer = newOffPoolWriter(configuration, "x")) {
            writer.newRow(firstDay).append();
            writer.newRow(timestampType.getDriver().add(firstDay, 'h', 1)).append();
            writer.newRow(timestampType.getDriver().addDays(firstDay, 1)).append();
            writer.commit();
        }
        execute("alter table x convert partition to parquet where timestamp >= 0;");

        intervals.clear();
        intervals.add(timestampType.getDriver().add(firstDay, 'm', 30));
        intervals.add(timestampType.getDriver().add(firstDay, 'h', 1));
    }

    private void testIntervals(int partitionBy, long increment, int rowCount, CharSequence expected, long expectedCount) throws Exception {
        assertMemoryLeak(() -> {
            TableModel model = new TableModel(configuration, "x", partitionBy)
                    .col("a", ColumnType.SYMBOL).indexed(true, 4)
                    .col("b", ColumnType.SYMBOL).indexed(true, 4)
                    .timestamp(timestampType.getTimestampType());
            AbstractCairoTest.create(model);

            final Rnd rnd = new Rnd();
            long timestamp = timestampType.getDriver().parseFloorLiteral("1980-01-01T00:00:00.000Z");
            try (TableWriter writer = newOffPoolWriter(configuration, "x")) {
                for (int i = 0; i < rowCount; i++) {
                    TableWriter.Row row = writer.newRow(timestamp);
                    row.putSym(0, rnd.nextChars(4));
                    row.putSym(1, rnd.nextChars(4));
                    row.append();
                    timestamp += increment;
                }
                writer.commit();

                timestamp = timestampType.getDriver().addYears(timestamp, 3);

                for (int i = 0; i < rowCount; i++) {
                    TableWriter.Row row = writer.newRow(timestamp);
                    row.putSym(0, rnd.nextChars(4));
                    row.putSym(1, rnd.nextChars(4));
                    row.append();
                    timestamp += increment;
                }
                writer.commit();
            }

            if (convertToParquet) {
                execute("alter table x convert partition to parquet where timestamp >= 0;");
            }

            try (
                    TableReader reader = newOffPoolReader(configuration, "x");
                    IntervalFwdPartitionFrameCursor cursor = new IntervalFwdPartitionFrameCursor(
                            configuration,
                            new RuntimeIntervalModel(
                                    ColumnType.getTimestampDriver(reader.getMetadata().getTimestampType()),
                                    reader.getPartitionedBy(),
                                    intervals
                            ),
                            reader.getMetadata().getTimestampIndex()
                    )
            ) {
                final TestTableReaderRecord record = new TestTableReaderRecord();
                cursor.of(reader, null);
                record.of(reader);

                assertEqualTimestamps(expected, record, cursor);

                if (!expected.isEmpty()) {
                    cursor.toTop();
                    assertIndexRowsMatchSymbol(cursor, record, 0, expectedCount);
                    cursor.toTop();
                    assertIndexRowsMatchSymbol(cursor, record, 1, expectedCount);
                }

                cursor.toTop();
                assertEqualTimestamps(expected, record, cursor);
            }
        });
    }

    private void testReload(long increment, LongList intervals, int rowCount, CharSequence expected1) throws Exception {
        assertMemoryLeak(() -> {
            TableToken x;
            TableModel model = new TableModel(configuration, "x", PartitionBy.DAY).
                    col("a", ColumnType.SYMBOL).indexed(true, 4).
                    col("b", ColumnType.SYMBOL).indexed(true, 4).
                    timestamp(timestampType.getTimestampType());
            x = AbstractCairoTest.create(model);

            final Rnd rnd = new Rnd();
            long timestamp = timestampType.getDriver().parseFloorLiteral("1980-01-01T00:00:00.000Z");

            GenericRecordMetadata metadata;

            final SqlExecutionContext executionContext = new SqlExecutionContextStub(engine);
            try (TableReader reader = engine.getReader(x)) {
                metadata = GenericRecordMetadata.copyOf(reader.getMetadata());
            }
            final TestTableReaderRecord record = new TestTableReaderRecord();
            IntList columnIndexes = new IntList();
            columnIndexes.add(0); // a
            columnIndexes.add(1); // b
            columnIndexes.add(2); // timestamp
            try (
                    final IntervalPartitionFrameCursorFactory factory = new IntervalPartitionFrameCursorFactory(
                            x,
                            0,
                            new RuntimeIntervalModel(
                                    ColumnType.getTimestampDriver(metadata.getTimestampType()),
                                    PartitionBy.DAY,
                                    intervals
                            ),
                            TestUtils.tableDescriptor(metadata),
                            ORDER_ASC,
                            null,
                            0,
                            false,
                            false
                    );
                    final PartitionFrameCursor cursor = factory.getCursor(executionContext, columnIndexes, ORDER_ASC)
            ) {
                // assert that there is nothing to start with
                record.of(cursor.getTableReader());

                assertEqualTimestamps("", record, cursor);

                try (TableWriter writer = newOffPoolWriter(configuration, "x")) {
                    for (int i = 0; i < rowCount; i++) {
                        TableWriter.Row row = writer.newRow(timestamp);
                        row.putSym(0, rnd.nextChars(4));
                        row.putSym(1, rnd.nextChars(4));
                        row.append();
                        timestamp += increment;
                    }
                    writer.commit();

                    Assert.assertTrue(cursor.reload());
                    assertEqualTimestamps(expected1, record, cursor);

                    timestamp = timestampType.getDriver().addYears(timestamp, 3);

                    for (int i = 0; i < rowCount; i++) {
                        TableWriter.Row row = writer.newRow(timestamp);
                        row.putSym(0, rnd.nextChars(4));
                        row.putSym(1, rnd.nextChars(4));
                        row.append();
                        timestamp += increment;
                    }
                    writer.commit();

                    Assert.assertTrue(cursor.reload());
                    assertEqualTimestamps(expected1, record, cursor);

                    Assert.assertFalse(cursor.reload());
                }

                if (convertToParquet) {
                    execute("alter table x convert partition to parquet where timestamp >= 0;");
                }

                try (TableWriter writer = getWriter(x)) {
                    writer.removeColumn("a");
                }

                try {
                    factory.getCursor(executionContext, new IntList(), ORDER_ASC);
                    Assert.fail();
                } catch (TableReferenceOutOfDateException ignored) {
                }
            }
        });
    }

    private static class CloseOrderTrackingParquetPartitionDecoder extends ParquetPartitionDecoder {
        private final DecoderCloseOrder closeOrder;
        private boolean borrower;

        private CloseOrderTrackingParquetPartitionDecoder(DecoderCloseOrder closeOrder) {
            this.closeOrder = closeOrder;
        }

        @Override
        public void close() {
            if (borrower) {
                closeOrder.borrowerOpen = false;
            } else if (closeOrder.borrowerOpen) {
                closeOrder.ownerClosedWithBorrowerOpen = true;
            }
            super.close();
        }

        @Override
        public void of(ParquetPartitionDecoder other) {
            super.of(other);
            borrower = true;
            closeOrder.borrowerCreated = true;
            closeOrder.borrowerOpen = true;
        }
    }

    private static class DecoderCloseOrder {
        private boolean borrowerCreated;
        private boolean borrowerOpen;
        private boolean ownerClosedWithBorrowerOpen;
    }

    private static class SearchRecordingCursor extends IntervalFwdPartitionFrameCursor {
        private final SearchRecordingFinder finder = new SearchRecordingFinder();

        private SearchRecordingCursor(CairoConfiguration configuration, RuntimeIntrinsicIntervalModel intervalModel, int timestampIndex) {
            super(configuration, intervalModel, timestampIndex);
        }

        @Override
        protected TimestampFinder initTimestampFinder(int partitionIndex, long baseRowCount) {
            return finder.of(super.initTimestampFinder(partitionIndex, baseRowCount));
        }
    }

    // Records the first row of each countBefore() search window; the unbounded form starts at row 0.
    private static class SearchRecordingFinder implements TimestampFinder {
        private final LongList searchLows = new LongList();
        private TimestampFinder delegate;

        @Override
        public long countBefore(long timestamp) {
            searchLows.add(0);
            return delegate.countBefore(timestamp);
        }

        @Override
        public long countBefore(long timestamp, long rowLo, long rowHi) {
            searchLows.add(rowLo);
            return delegate.countBefore(timestamp, rowLo, rowHi);
        }

        @Override
        public long countThrough(long timestamp) {
            return delegate.countThrough(timestamp);
        }

        @Override
        public long countThrough(long timestamp, long rowLo, long rowHi) {
            return delegate.countThrough(timestamp, rowLo, rowHi);
        }

        @Override
        public long maxTimestampUpperBound() {
            return delegate.maxTimestampUpperBound();
        }

        @Override
        public long minTimestampLowerBound() {
            return delegate.minTimestampLowerBound();
        }

        @Override
        public void prepare() {
            delegate.prepare();
        }

        private SearchRecordingFinder of(TimestampFinder delegate) {
            this.delegate = delegate;
            return this;
        }
    }
}
