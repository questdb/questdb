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

package io.questdb.test.cairo.mv;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.RowExpiryCleanupJob;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.TxWriter;
import io.questdb.cairo.security.ReadOnlySecurityContext;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.TableMetadata;
import io.questdb.cairo.wal.WalEventCursor;
import io.questdb.cairo.wal.WalTxnTypeHandler;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.TestTimestampType;
import io.questdb.test.cairo.parquet.ParquetCommitTestUtils;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collection;

/**
 * Parquet partitions of materialized views under the operator's control: {@code ALTER MATERIALIZED VIEW ... CONVERT
 * PARTITION TO PARQUET | NATIVE} converts existing partitions, and {@code FORMAT PARQUET}, on {@code CREATE
 * MATERIALIZED VIEW} or through {@code ALTER MATERIALIZED VIEW ... SET FORMAT}, makes the partitions the view gets
 * from then on born in Parquet. Refreshes write their replace commits into such partitions, and the view equals its
 * query. Backfills into the frozen zone of a view with {@code REFRESH LIMIT} land in them as well.
 * <p>
 * The tests seal a view partition the way Enterprise's storage policy does, as {@link MatViewSealedZoneTest} does: with
 * an event in the view's WAL whose apply, through this class's engine, sets the partition's read-only flag.
 */
@RunWith(Parameterized.class)
public class MatViewParquetTest extends AbstractCairoTest {
    private static final String EVERY_TYPE_LONG_TEXT = "long-\u00e9\ud834\udd1e-".repeat(20);
    // column, type, and the literal of each value class: NULL, zero or empty, the smallest, the largest, other;
    // BOOLEAN, BYTE, SHORT and CHAR have no NULL
    private static final String[][] EVERY_TYPE_VALUES = {
            {"bo", "BOOLEAN", "NULL", "false", "false", "true", "true"},
            {"bt", "BYTE", "NULL", "0::BYTE", "(-128)::BYTE", "127::BYTE", "7::BYTE"},
            {"sh", "SHORT", "NULL", "0::SHORT", "(-32768)::SHORT", "32767::SHORT", "300::SHORT"},
            {"ch", "CHAR", "NULL", "'a'", "'\u042f'", "'z'", "'\u20ac'"},
            {"i", "INT", "NULL", "0", "-2147483647", "2147483647", "7"},
            {"l", "LONG", "NULL", "0", "-9223372036854775807", "9223372036854775807", "42"},
            {"f", "FLOAT", "NULL", "(-0.0)::FLOAT", "(-3.4E38)::FLOAT", "3.4E38::FLOAT", "1.5E-30::FLOAT"},
            {"d", "DOUBLE", "NULL", "-0.0", "-1.7976931348623157E308", "1.7976931348623157E308", "4.9E-324"},
            {"dt", "DATE", "NULL", "'1970-01-01'::DATE", "'1969-12-31T23:59:59.999Z'::DATE", "'9999-12-31'::DATE", "'2024-02-29'::DATE"},
            {"tm", "TIMESTAMP", "NULL", "'1970-01-01T00:00:00.000000Z'::TIMESTAMP", "'1900-01-01T00:00:00.000001Z'::TIMESTAMP", "'2262-01-01T00:00:00.000000Z'::TIMESTAMP", "'2024-02-29T12:00:00.000000Z'::TIMESTAMP"},
            {"tn", "TIMESTAMP_NS", "NULL", "'1970-01-01T00:00:00.000000000Z'::TIMESTAMP_NS", "'1900-01-01T00:00:00.000000001Z'::TIMESTAMP_NS", "'2262-04-11T00:00:00.000000000Z'::TIMESTAMP_NS", "'2024-02-29T12:00:00.123456789Z'::TIMESTAMP_NS"},
            {"u", "UUID", "NULL", "'00000000-0000-0000-0000-000000000000'", "'80000000-0000-0000-0000-000000000001'", "'ffffffff-ffff-ffff-ffff-ffffffffffff'", "'11111111-2222-3333-4444-555555555555'"},
            {"ip", "IPv4", "NULL", "'0.0.0.1'", "'1.2.3.4'", "'255.255.255.255'", "'10.0.0.7'"},
            {"l256", "LONG256", "NULL", "'0x01'::LONG256", "'0x8000000000000000000000000000000000000000000000000000000000000001'::LONG256", "'0x7fffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff'::LONG256", "'0x2a'::LONG256"},
            {"g1", "GEOHASH(1c)", "NULL", "#0", "#z", "#u", "#s"},
            {"g3", "GEOHASH(3c)", "NULL", "#000", "#zzz", "#u33", "#sp0"},
            {"g6", "GEOHASH(6c)", "NULL", "#000000", "#zzzzzz", "#u33d8b", "#sp052r"},
            {"g12", "GEOHASH(12c)", "NULL", "#000000000000", "#zzzzzzzzzzzz", "#u33d8b121234", "#sp052r0h1234"},
            {"d2", "DECIMAL(2, 1)", "NULL", "'0'::DECIMAL(2, 1)", "'-9.9'::DECIMAL(2, 1)", "'9.9'::DECIMAL(2, 1)", "'1.5'::DECIMAL(2, 1)"},
            {"d4", "DECIMAL(4, 2)", "NULL", "'0'::DECIMAL(4, 2)", "'-99.99'::DECIMAL(4, 2)", "'99.99'::DECIMAL(4, 2)", "'1.25'::DECIMAL(4, 2)"},
            {"d9", "DECIMAL(9, 3)", "NULL", "'0'::DECIMAL(9, 3)", "'-999999.999'::DECIMAL(9, 3)", "'999999.999'::DECIMAL(9, 3)", "'1.125'::DECIMAL(9, 3)"},
            {"d18", "DECIMAL(18, 2)", "NULL", "'0'::DECIMAL(18, 2)", "'-9999999999999999.99'::DECIMAL(18, 2)", "'9999999999999999.99'::DECIMAL(18, 2)", "'1.25'::DECIMAL(18, 2)"},
            {"d38", "DECIMAL(38, 4)", "NULL", "'0'::DECIMAL(38, 4)", "'-" + "9".repeat(34) + ".9999'::DECIMAL(38, 4)", "'" + "9".repeat(34) + ".9999'::DECIMAL(38, 4)", "'12.3456'::DECIMAL(38, 4)"},
            {"d76", "DECIMAL(76, 10)", "NULL", "'0'::DECIMAL(76, 10)", "'-" + "9".repeat(66) + "." + "9".repeat(10) + "'::DECIMAL(76, 10)", "'" + "9".repeat(66) + "." + "9".repeat(10) + "'::DECIMAL(76, 10)", "'1.0000000001'::DECIMAL(76, 10)"},
            {"vc", "VARCHAR", "NULL", "''", "'\u00e9\ud834\udd1e'", "'" + EVERY_TYPE_LONG_TEXT + "'", "'vc'"},
            {"st", "STRING", "NULL", "''", "'\u042f\ud834\udd1e'", "'" + EVERY_TYPE_LONG_TEXT + "'", "'st'"},
            {"sy", "SYMBOL", "NULL", "''", "'\u00e9'", "'k1'", "'k2'"},
            {"bin", "BINARY", "NULL", "from_base64('')", "from_base64('Yg==')", "from_base64('" + Base64.getEncoder().encodeToString(EVERY_TYPE_LONG_TEXT.getBytes(StandardCharsets.UTF_8)) + "')", "from_base64('eHl6')"},
            {"arr", "DOUBLE[]", "NULL", "ARRAY[0.0]", "ARRAY[-1.5, 2.5]", "ARRAY[1.0, 2.0, 3.0]", "ARRAY[4.5]"},
            {"arr2", "DOUBLE[][]", "NULL", "ARRAY[[0.0]]", "ARRAY[[1.0, 2.0], [3.0, 4.0]]", "ARRAY[[-1.5]]", "ARRAY[[5.0, 6.0]]"}
    };
    private static final String FOUR_DAYS = """
            ts\tsym\tprice
            2024-01-01T00:00:00.000000Z\ta\t1.0
            2024-01-02T00:00:00.000000Z\tb\t2.0
            2024-01-03T00:00:00.000000Z\tc\t3.0
            2024-01-04T00:00:00.000000Z\td\t4.0
            """;
    private static final Log LOG = LogFactory.getLog(MatViewParquetTest.class);
    // A WAL event type of a downstream distribution, see WalTxnType. Its apply makes the partition at the timestamp in
    // its payload read-only, as Enterprise's PARTITION_SEAL does.
    private static final byte SEAL_TXN_TYPE = 64;
    private static final String VIEW_SQL = "SELECT ts, sym, last(price) AS price FROM base SAMPLE BY 1h";
    private final TestTimestampType timestampType;

    public MatViewParquetTest(TestTimestampType timestampType) {
        this.timestampType = timestampType;
    }

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> params() {
        return Arrays.asList(new Object[][]{
                {TestTimestampType.MICRO}, {TestTimestampType.NANO}
        });
    }

    @BeforeClass
    public static void setUpStatic() throws Exception {
        AbstractCairoTest.engineFactory = configuration -> new CairoEngine(configuration) {
            @Override
            public WalTxnTypeHandler getWalTxnTypeHandler() {
                return MatViewParquetTest::applySeal;
            }
        };
        AbstractCairoTest.setUpStatic();
    }

    @Test
    public void testAlterSetFormat() throws Exception {
        // SET FORMAT changes the format of the partitions the view gets from then on, through the view's WAL. The
        // view's existing partitions keep their format, and refreshes write into them in it.
        assertMemoryLeak(() -> {
            createBaseAndView();
            execute("ALTER MATERIALIZED VIEW price_1h SET FORMAT PARQUET");
            assertTableFormat("price_1h", TableUtils.TABLE_FORMAT_NATIVE);
            drainWalQueue();
            assertTableFormat("price_1h", TableUtils.TABLE_FORMAT_PARQUET);
            assertShowCreate("price_1h", VIEW_SQL, " PARTITION BY DAY FORMAT PARQUET;");

            execute("INSERT INTO base VALUES ('b', 22.0, '2024-01-02T00:20:00.000000Z'), ('e', 5.0, '2024-01-05T00:10:00.000000Z')");
            drainWalAndMatViewQueues();
            assertViewRows("price_1h", """
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-02T00:00:00.000000Z\tb\t22.0
                    2024-01-03T00:00:00.000000Z\tc\t3.0
                    2024-01-04T00:00:00.000000Z\td\t4.0
                    2024-01-05T00:00:00.000000Z\te\t5.0
                    """);
            assertPartitions("price_1h", """
                    name\tisParquet\treadOnly
                    2024-01-01\tfalse\tfalse
                    2024-01-02\tfalse\tfalse
                    2024-01-03\tfalse\tfalse
                    2024-01-04\tfalse\tfalse
                    2024-01-05\ttrue\tfalse
                    """);

            execute("ALTER MATERIALIZED VIEW price_1h SET FORMAT NATIVE");
            drainWalQueue();
            assertTableFormat("price_1h", TableUtils.TABLE_FORMAT_NATIVE);
            assertShowCreate("price_1h", VIEW_SQL, " PARTITION BY DAY;");

            execute("INSERT INTO base VALUES ('e', 55.0, '2024-01-05T00:20:00.000000Z'), ('f', 6.0, '2024-01-06T00:10:00.000000Z')");
            drainWalAndMatViewQueues();
            assertViewRows("price_1h", """
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-02T00:00:00.000000Z\tb\t22.0
                    2024-01-03T00:00:00.000000Z\tc\t3.0
                    2024-01-04T00:00:00.000000Z\td\t4.0
                    2024-01-05T00:00:00.000000Z\te\t55.0
                    2024-01-06T00:00:00.000000Z\tf\t6.0
                    """);
            assertPartitions("price_1h", """
                    name\tisParquet\treadOnly
                    2024-01-01\tfalse\tfalse
                    2024-01-02\tfalse\tfalse
                    2024-01-03\tfalse\tfalse
                    2024-01-04\tfalse\tfalse
                    2024-01-05\ttrue\tfalse
                    2024-01-06\tfalse\tfalse
                    """);
            assertViewMatchesQuery();
            assertViewValid("price_1h");
        });
    }

    @Test
    public void testAlterSetFormatErrors() throws Exception {
        // ALTER TABLE's grammar and errors.
        assertMemoryLeak(() -> {
            createBaseAndView();
            final long viewTxns = walTxnCount("price_1h");
            final String setWhat = "'ttl', 'expire', 'refresh' or 'format' expected";
            assertError("ALTER MATERIALIZED VIEW price_1h SET", null, setWhat);
            assertError("ALTER MATERIALIZED VIEW price_1h SET foo", "foo", setWhat);
            assertError("ALTER MATERIALIZED VIEW price_1h SET FORMAT", null, "'parquet' or 'native' expected");
            assertError("ALTER MATERIALIZED VIEW price_1h SET FORMAT;", ";", "'parquet' or 'native' expected");
            assertError("ALTER MATERIALIZED VIEW price_1h SET FORMAT foo", "foo", "'parquet' or 'native' expected");
            assertError("ALTER MATERIALIZED VIEW price_1h SET FORMAT 'parquet'", "'parquet'", "'parquet' or 'native' expected");
            assertError("ALTER MATERIALIZED VIEW price_1h SET FORMAT PARQUET foo", "foo", "unexpected token [foo]");
            drainWalQueue();
            Assert.assertEquals(viewTxns, walTxnCount("price_1h"));
            assertTableFormat("price_1h", TableUtils.TABLE_FORMAT_NATIVE);

            // keywords in any letter case, and a quoted view name
            execute("alter materialized view \"price_1h\" set format parquet");
            drainWalQueue();
            assertTableFormat("price_1h", TableUtils.TABLE_FORMAT_PARQUET);
        });
    }

    @Test
    public void testBackfillIntoEmptyFormatParquetView() throws Exception {
        // A backfill into a FORMAT PARQUET view without rows gives the view its first partition, born in Parquet.
        // Later backfills append to that partition and add one after it. The view's first refresh then writes the
        // days past its REFRESH LIMIT into a Parquet partition and keeps the backfilled rows, and so does a FULL
        // refresh.
        assertMemoryLeak(() -> {
            currentMicros = parseFloorPartialTimestamp("2024-01-10T00:00:00.000000Z");
            createBase();
            insertFourDays();
            execute("INSERT INTO base VALUES ('i', 9.0, '2024-01-09T00:10:00.000000Z')");
            drainWalQueue();
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY FORMAT PARQUET");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 2 DAYS");
            drainWalAndMatViewQueues();
            assertViewRows("price_1h", "ts\tsym\tprice\n");

            execute("INSERT INTO price_1h VALUES ('2024-01-02T05:00:00.000000Z', 'x', 20.0)");
            drainWalQueue();
            assertPartitions("price_1h", """
                    name\tisParquet\treadOnly
                    2024-01-02\ttrue\tfalse
                    """);
            execute("INSERT INTO price_1h VALUES ('2024-01-02T07:00:00.000000Z', 'x', 21.0), ('2024-01-02T09:00:00.000000Z', 'x', 22.0)");
            execute("INSERT INTO price_1h VALUES ('2024-01-03T05:00:00.000000Z', 'y', 30.0)");
            drainWalQueue();
            final String backfilledRows = """
                    ts\tsym\tprice
                    2024-01-02T05:00:00.000000Z\tx\t20.0
                    2024-01-02T07:00:00.000000Z\tx\t21.0
                    2024-01-02T09:00:00.000000Z\tx\t22.0
                    2024-01-03T05:00:00.000000Z\ty\t30.0
                    """;
            assertViewRows("price_1h", backfilledRows);
            assertPartitions("price_1h", """
                    name\tisParquet\treadOnly
                    2024-01-02\ttrue\tfalse
                    2024-01-03\ttrue\tfalse
                    """);

            final String refreshedRows = backfilledRows + "2024-01-09T00:00:00.000000Z\ti\t9.0\n";
            final String refreshedPartitions = """
                    name\tisParquet\treadOnly
                    2024-01-02\ttrue\tfalse
                    2024-01-03\ttrue\tfalse
                    2024-01-09\ttrue\tfalse
                    """;
            for (String refresh : new String[]{"INCREMENTAL", "FULL"}) {
                execute("REFRESH MATERIALIZED VIEW price_1h " + refresh);
                drainWalAndMatViewQueues();
                assertViewRows("price_1h", refreshedRows);
                assertPartitions("price_1h", refreshedPartitions);
            }
            assertNotSuspended("price_1h");
            assertViewValid("price_1h");
            assertViewCaughtUp("price_1h");
        });
    }

    @Test
    public void testBackfillIntoParquetPartitions() throws Exception {
        // A view with REFRESH LIMIT takes user rows below its limit, the frozen zone, and refreshes leave them alone,
        // in Parquet partitions as in native ones. Two views take the same backfills: price_1h, FORMAT PARQUET with an
        // indexed SYMBOL, and conv_1h, native, whose frozen days CONVERT PARTITION turned to Parquet. In both views
        // 2024-01-02 spans two row groups of 4 rows. The backfills go before its first row, into its first row group
        // and between its row groups; after the last row of a partition and into the next partition, in one commit;
        // and into a day without a partition, which price_1h gets in Parquet and conv_1h in native. A refresh of late
        // base rows, in the frozen zone and past it, and a FULL refresh keep the backfilled rows. Once a longer limit
        // takes the frozen days back, a FULL refresh replaces them with the rows of the views' SQL.
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4);
        assertMemoryLeak(() -> {
            currentMicros = parseFloorPartialTimestamp("2024-01-10T00:00:00.000000Z");
            final String[] views = {"price_1h", "conv_1h"};
            createBase();
            execute("CREATE MATERIALIZED VIEW price_1h AS (" + VIEW_SQL + "), INDEX (sym) PARTITION BY DAY FORMAT PARQUET");
            execute("CREATE MATERIALIZED VIEW conv_1h AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("""
                    INSERT INTO base VALUES
                    ('a', 1.0, '2024-01-01T02:10:00.000000Z'), ('a', 1.1, '2024-01-01T06:10:00.000000Z'), ('a', 1.2, '2024-01-01T10:10:00.000000Z'),
                    ('b', 2.0, '2024-01-02T01:10:00.000000Z'), ('b', 2.1, '2024-01-02T03:10:00.000000Z'), ('b', 2.2, '2024-01-02T05:10:00.000000Z'),
                    ('b', 2.3, '2024-01-02T07:10:00.000000Z'), ('b', 2.4, '2024-01-02T09:10:00.000000Z'), ('b', 2.5, '2024-01-02T11:10:00.000000Z'),
                    ('b', 2.6, '2024-01-02T13:10:00.000000Z'), ('b', 2.7, '2024-01-02T15:10:00.000000Z'),
                    ('c', 3.0, '2024-01-03T02:10:00.000000Z'), ('c', 3.1, '2024-01-03T06:10:00.000000Z'), ('c', 3.2, '2024-01-03T10:10:00.000000Z'),
                    ('d', 4.0, '2024-01-04T02:10:00.000000Z'), ('d', 4.1, '2024-01-04T06:10:00.000000Z'), ('d', 4.2, '2024-01-04T10:10:00.000000Z'),
                    ('i', 9.0, '2024-01-09T00:10:00.000000Z')
                    """);
            drainWalAndMatViewQueues();
            execute("ALTER MATERIALIZED VIEW conv_1h CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-05'");
            for (String view : views) {
                execute("ALTER MATERIALIZED VIEW " + view + " SET REFRESH LIMIT 2 DAYS");
            }
            drainWalAndMatViewQueues();
            // 01:00 to 07:00, and 09:00 to 15:00
            for (String view : views) {
                Assert.assertEquals(view, 2, ParquetCommitTestUtils.parquetRowGroupCount(engine, view, 1));
                Assert.assertEquals(view, 4, ParquetCommitTestUtils.parquetRowGroupRowCount(engine, view, 1, 0));
                Assert.assertEquals(view, 4, ParquetCommitTestUtils.parquetRowGroupRowCount(engine, view, 1, 1));
            }
            // 2 days before the base's last row, which is before the clock, at the floor of its bucket
            assertQuery("SELECT view_name, backfill_max_ts FROM materialized_views() ORDER BY view_name")
                    .noLeakCheck()
                    .returns("""
                            view_name\tbackfill_max_ts
                            conv_1h\t2024-01-07T00:00:00.000000Z
                            price_1h\t2024-01-07T00:00:00.000000Z
                            """);

            final String[] backfills = {
                    """
                    VALUES
                    ('2024-01-02T00:00:00.000000Z', 'x', 20.0),
                    ('2024-01-02T04:00:00.000000Z', 'x', 21.0),
                    ('2024-01-02T08:00:00.000000Z', 'x', 22.0)
                    """,
                    "VALUES ('2024-01-03T12:00:00.000000Z', 'y', 30.0), ('2024-01-04T04:00:00.000000Z', 'y', 31.0)",
                    "VALUES ('2024-01-06T05:00:00.000000Z', 'z', 40.0)"
            };
            for (String view : views) {
                for (String backfill : backfills) {
                    execute("INSERT INTO " + view + ' ' + backfill);
                }
            }
            drainWalAndMatViewQueues();
            final String frozenRows = """
                    ts\tsym\tprice
                    2024-01-01T02:00:00.000000Z\ta\t1.0
                    2024-01-01T06:00:00.000000Z\ta\t1.1
                    2024-01-01T10:00:00.000000Z\ta\t1.2
                    2024-01-02T00:00:00.000000Z\tx\t20.0
                    2024-01-02T01:00:00.000000Z\tb\t2.0
                    2024-01-02T03:00:00.000000Z\tb\t2.1
                    2024-01-02T04:00:00.000000Z\tx\t21.0
                    2024-01-02T05:00:00.000000Z\tb\t2.2
                    2024-01-02T07:00:00.000000Z\tb\t2.3
                    2024-01-02T08:00:00.000000Z\tx\t22.0
                    2024-01-02T09:00:00.000000Z\tb\t2.4
                    2024-01-02T11:00:00.000000Z\tb\t2.5
                    2024-01-02T13:00:00.000000Z\tb\t2.6
                    2024-01-02T15:00:00.000000Z\tb\t2.7
                    2024-01-03T02:00:00.000000Z\tc\t3.0
                    2024-01-03T06:00:00.000000Z\tc\t3.1
                    2024-01-03T10:00:00.000000Z\tc\t3.2
                    2024-01-03T12:00:00.000000Z\ty\t30.0
                    2024-01-04T02:00:00.000000Z\td\t4.0
                    2024-01-04T04:00:00.000000Z\ty\t31.0
                    2024-01-04T06:00:00.000000Z\td\t4.1
                    2024-01-04T10:00:00.000000Z\td\t4.2
                    2024-01-06T05:00:00.000000Z\tz\t40.0
                    """;
            final String parquetPartitions = """
                    name\tisParquet\treadOnly
                    2024-01-01\ttrue\tfalse
                    2024-01-02\ttrue\tfalse
                    2024-01-03\ttrue\tfalse
                    2024-01-04\ttrue\tfalse
                    2024-01-06\ttrue\tfalse
                    2024-01-09\ttrue\tfalse
                    """;
            final String convertedPartitions = """
                    name\tisParquet\treadOnly
                    2024-01-01\ttrue\tfalse
                    2024-01-02\ttrue\tfalse
                    2024-01-03\ttrue\tfalse
                    2024-01-04\ttrue\tfalse
                    2024-01-06\tfalse\tfalse
                    2024-01-09\tfalse\tfalse
                    """;
            for (String view : views) {
                assertViewRows(view, frozenRows + "2024-01-09T00:00:00.000000Z\ti\t9.0\n");
            }
            assertPartitions("price_1h", parquetPartitions);
            assertPartitions("conv_1h", convertedPartitions);
            // the index of price_1h finds the backfilled rows
            final String[][] backfilledRowsBySymbol = {
                    {"x", """
                            2024-01-02T00:00:00.000000Z\tx\t20.0
                            2024-01-02T04:00:00.000000Z\tx\t21.0
                            2024-01-02T08:00:00.000000Z\tx\t22.0
                            """},
                    {"y", """
                            2024-01-03T12:00:00.000000Z\ty\t30.0
                            2024-01-04T04:00:00.000000Z\ty\t31.0
                            """},
                    {"z", "2024-01-06T05:00:00.000000Z\tz\t40.0\n"}
            };
            for (String[] symbolAndRows : backfilledRowsBySymbol) {
                assertQuery("price_1h WHERE sym = '" + symbolAndRows[0] + "'")
                        .timestamp("ts")
                        .noLeakCheck()
                        .withPlanContaining("Index forward scan on: sym")
                        .returns(replaceTs("ts\tsym\tprice\n" + symbolAndRows[1]));
            }

            // late base rows into a frozen bucket that holds a backfilled row, into a frozen day without a view
            // partition, and past the limit
            execute("""
                    INSERT INTO base VALUES
                    ('b', 99.0, '2024-01-02T04:20:00.000000Z'),
                    ('e', 5.0, '2024-01-05T01:10:00.000000Z'),
                    ('i', 19.0, '2024-01-09T00:20:00.000000Z'),
                    ('j', 10.0, '2024-01-09T05:10:00.000000Z')
                    """);
            drainWalAndMatViewQueues();
            final String refreshedRows = frozenRows + """
                    2024-01-09T00:00:00.000000Z\ti\t19.0
                    2024-01-09T05:00:00.000000Z\tj\t10.0
                    """;
            for (String view : views) {
                assertViewRows(view, refreshedRows);
                execute("REFRESH MATERIALIZED VIEW " + view + " FULL");
            }
            drainWalAndMatViewQueues();
            for (String view : views) {
                assertViewRows(view, refreshedRows);
            }
            assertPartitions("price_1h", parquetPartitions);
            assertPartitions("conv_1h", convertedPartitions);

            for (String view : views) {
                execute("ALTER MATERIALIZED VIEW " + view + " SET REFRESH LIMIT 30 DAYS");
            }
            drainWalAndMatViewQueues();
            for (String view : views) {
                execute("REFRESH MATERIALIZED VIEW " + view + " FULL");
            }
            drainWalAndMatViewQueues();
            for (String view : views) {
                assertSqlEquals(view + " ORDER BY ts, sym", "(" + VIEW_SQL + ") ORDER BY ts, sym");
            }
            assertPartitions("price_1h", """
                    name\tisParquet\treadOnly
                    2024-01-01\ttrue\tfalse
                    2024-01-02\ttrue\tfalse
                    2024-01-03\ttrue\tfalse
                    2024-01-04\ttrue\tfalse
                    2024-01-05\ttrue\tfalse
                    2024-01-09\ttrue\tfalse
                    """);
            assertPartitions("conv_1h", """
                    name\tisParquet\treadOnly
                    2024-01-01\ttrue\tfalse
                    2024-01-02\ttrue\tfalse
                    2024-01-03\ttrue\tfalse
                    2024-01-04\ttrue\tfalse
                    2024-01-05\tfalse\tfalse
                    2024-01-09\tfalse\tfalse
                    """);
            for (String view : views) {
                assertNotSuspended(view);
                assertViewValid(view);
                assertViewCaughtUp(view);
            }
        });
    }

    @Test
    public void testChainedViewsWithFormatParquet() throws Exception {
        // A view over a FORMAT PARQUET view reads its parent's Parquet partitions, and writes into its own.
        assertMemoryLeak(() -> {
            createBase();
            execute("CREATE MATERIALIZED VIEW price_1h AS (" + VIEW_SQL + ") PARTITION BY DAY FORMAT PARQUET");
            execute("CREATE MATERIALIZED VIEW price_1d AS (SELECT ts, sym, max(price) AS price FROM price_1h SAMPLE BY 1d) PARTITION BY DAY FORMAT PARQUET");
            insertFourDays();
            drainParentAndChild();
            execute("INSERT INTO base VALUES ('b', 22.0, '2024-01-02T05:10:00.000000Z'), ('e', 5.0, '2024-01-05T00:10:00.000000Z')");
            drainParentAndChild();
            final String childRows = """
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-02T00:00:00.000000Z\tb\t22.0
                    2024-01-03T00:00:00.000000Z\tc\t3.0
                    2024-01-04T00:00:00.000000Z\td\t4.0
                    2024-01-05T00:00:00.000000Z\te\t5.0
                    """;
            assertViewRows("price_1d", childRows);
            assertSqlEquals("price_1d ORDER BY ts, sym", "(SELECT ts, sym, max(price) AS price FROM price_1h SAMPLE BY 1d) ORDER BY ts, sym");
            assertViewMatchesQuery();
            for (String view : new String[]{"price_1h", "price_1d"}) {
                assertPartitions(view, """
                        name\tisParquet\treadOnly
                        2024-01-01\ttrue\tfalse
                        2024-01-02\ttrue\tfalse
                        2024-01-03\ttrue\tfalse
                        2024-01-04\ttrue\tfalse
                        2024-01-05\ttrue\tfalse
                        """);
                assertViewValid(view);
            }
        });
    }

    @Test
    public void testConvertMissingPartitionSkipsTransaction() throws Exception {
        // The executing node does not check that the partitions exist, the WAL apply does: a partition the view lacks,
        // and a WHERE that matches none, skip the view's WAL transaction without suspending the view's WAL.
        assertMemoryLeak(() -> {
            createBaseAndView();
            for (String sql : new String[]{
                    "ALTER MATERIALIZED VIEW price_1h CONVERT PARTITION TO PARQUET LIST '2024-01-09'",
                    "ALTER MATERIALIZED VIEW price_1h CONVERT PARTITION TO NATIVE LIST '2024-01-09'",
                    "ALTER MATERIALIZED VIEW price_1h CONVERT PARTITION TO PARQUET WHERE ts > '2030-01-01'"
            }) {
                execute(sql);
                drainWalQueue();
                assertNotSuspended("price_1h");
                assertQuery("SELECT writerTxn = sequencerTxn applied FROM wal_tables() WHERE name = 'price_1h'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("applied\ntrue\n");
            }

            // the view's WAL goes on
            execute("ALTER MATERIALIZED VIEW price_1h CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            drainWalQueue();
            assertNotSuspended("price_1h");
            assertPartitions("price_1h", """
                    name\tisParquet\treadOnly
                    2024-01-01\ttrue\tfalse
                    2024-01-02\tfalse\tfalse
                    2024-01-03\tfalse\tfalse
                    2024-01-04\tfalse\tfalse
                    """);
            assertViewRows("price_1h", FOUR_DAYS);
        });
    }

    @Test
    public void testConvertPartitionBothWays() throws Exception {
        // CONVERT goes through the view's WAL, and the apply converts the partitions. Refreshes write into the
        // converted partitions, the active one included, and the view equals its query throughout.
        assertMemoryLeak(() -> {
            createBaseAndView();
            final String sql = "ALTER MATERIALIZED VIEW price_1h CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-04'";
            execute(sql);
            assertPartitions("price_1h", """
                    name\tisParquet\treadOnly
                    2024-01-01\tfalse\tfalse
                    2024-01-02\tfalse\tfalse
                    2024-01-03\tfalse\tfalse
                    2024-01-04\tfalse\tfalse
                    """);
            drainWalQueue();
            assertPartitions("price_1h", """
                    name\tisParquet\treadOnly
                    2024-01-01\ttrue\tfalse
                    2024-01-02\tfalse\tfalse
                    2024-01-03\tfalse\tfalse
                    2024-01-04\ttrue\tfalse
                    """);
            assertViewRows("price_1h", FOUR_DAYS);

            execute("""
                    INSERT INTO base VALUES
                    ('a', 11.0, '2024-01-01T00:20:00.000000Z'),
                    ('e', 5.0, '2024-01-04T05:10:00.000000Z'),
                    ('f', 6.0, '2024-01-05T00:10:00.000000Z')
                    """);
            drainWalAndMatViewQueues();
            assertViewRows("price_1h", """
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t11.0
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    2024-01-03T00:00:00.000000Z\tc\t3.0
                    2024-01-04T00:00:00.000000Z\td\t4.0
                    2024-01-04T05:00:00.000000Z\te\t5.0
                    2024-01-05T00:00:00.000000Z\tf\t6.0
                    """);
            assertPartitions("price_1h", """
                    name\tisParquet\treadOnly
                    2024-01-01\ttrue\tfalse
                    2024-01-02\tfalse\tfalse
                    2024-01-03\tfalse\tfalse
                    2024-01-04\ttrue\tfalse
                    2024-01-05\tfalse\tfalse
                    """);
            assertViewMatchesQuery();

            execute("ALTER MATERIALIZED VIEW price_1h CONVERT PARTITION TO NATIVE WHERE ts < '2024-01-02'");
            drainWalQueue();
            assertPartitions("price_1h", """
                    name\tisParquet\treadOnly
                    2024-01-01\tfalse\tfalse
                    2024-01-02\tfalse\tfalse
                    2024-01-03\tfalse\tfalse
                    2024-01-04\ttrue\tfalse
                    2024-01-05\tfalse\tfalse
                    """);
            execute("INSERT INTO base VALUES ('a', 111.0, '2024-01-01T00:30:00.000000Z')");
            drainWalAndMatViewQueues();
            assertViewRows("price_1h", """
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t111.0
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    2024-01-03T00:00:00.000000Z\tc\t3.0
                    2024-01-04T00:00:00.000000Z\td\t4.0
                    2024-01-04T05:00:00.000000Z\te\t5.0
                    2024-01-05T00:00:00.000000Z\tf\t6.0
                    """);
            assertViewMatchesQuery();
            assertViewValid("price_1h");
            assertViewCaughtUp("price_1h");
        });
    }

    @Test
    public void testConvertPartitionErrors() throws Exception {
        // ALTER TABLE's grammar and errors. None of the statements reaches the view's WAL.
        assertMemoryLeak(() -> {
            createBaseAndView();
            final long viewTxns = walTxnCount("price_1h");
            final String prefix = "ALTER MATERIALIZED VIEW price_1h CONVERT";
            assertError(prefix, null, "'partition' expected");
            assertError(prefix + " foo", "foo", "'partition' expected");
            assertError(prefix + " PARTITION", null, "'to' expected");
            assertError(prefix + " PARTITION foo", "foo", "'to' expected");
            assertError(prefix + " PARTITION TO", null, "'parquet' or 'native' expected");
            assertError(prefix + " PARTITION TO foo", "foo", "'parquet' or 'native' expected");
            assertError(prefix + " PARTITION TO PARQUET", null, "'list' or 'where' expected");
            assertError(prefix + " PARTITION TO PARQUET foo", "foo", "'list' or 'where' expected");
            assertError(prefix + " PARTITION TO PARQUET LIST", null, "partition name expected");
            assertError(prefix + " PARTITION TO PARQUET LIST '2024-01-no'", "'2024-01-no'", "'yyyy-MM-dd' expected, found [ts=2024-01-no]");
            assertError(prefix + " PARTITION TO PARQUET LIST '2024-01-01' '2024-01-02'", "'2024-01-02'", "',' expected");
            assertError(prefix + " PARTITION TO PARQUET WHERE sym = 'a'", "sym", "Invalid column: sym");
            assertError(prefix + " PARTITION TO PARQUET WHERE ts > 0 foo", "foo", "unexpected token");
            assertError(prefix + " PARTITION TO PARQUET LIST '2024-01-01' WITH (bloom_filter_columns = 'nope')", "'nope'", "bloom_filter_columns contains non-existent column: nope");
            assertError(prefix + " PARTITION TO NATIVE LIST '2024-01-01' WITH (fpp = 0.1)", "WITH", "',' expected");
            drainWalQueue();
            Assert.assertEquals(viewTxns, walTxnCount("price_1h"));
            assertPartitions("price_1h", """
                    name\tisParquet\treadOnly
                    2024-01-01\tfalse\tfalse
                    2024-01-02\tfalse\tfalse
                    2024-01-03\tfalse\tfalse
                    2024-01-04\tfalse\tfalse
                    """);

            // keywords in any letter case, a quoted view name, and the WITH clause on the view's columns
            execute("alter materialized view \"price_1h\" convert partition to parquet list '2024-01-02' with (bloom_filter_columns = 'sym', fpp = '0.05')");
            drainWalQueue();
            assertPartitions("price_1h", """
                    name\tisParquet\treadOnly
                    2024-01-01\tfalse\tfalse
                    2024-01-02\ttrue\tfalse
                    2024-01-03\tfalse\tfalse
                    2024-01-04\tfalse\tfalse
                    """);
            assertViewRows("price_1h", FOUR_DAYS);
        });
    }

    @Test
    public void testConvertPartitionWithBindVariable() throws Exception {
        // The view's WAL keeps the statement with the values bound to it, and the partitions the bound value selects
        // convert when the WAL applies.
        assertMemoryLeak(() -> {
            createBaseAndView();
            try {
                bindVariableService.clear();
                bindVariableService.setInt(0, 1);
                execute("ALTER MATERIALIZED VIEW price_1h CONVERT PARTITION TO PARQUET WHERE ts < dateadd('d', -$1, '2024-01-03T00:00:00.000000Z'::timestamp)");
                // a value bound later belongs to another statement
                bindVariableService.setInt(0, 0);
                drainWalQueue();
            } finally {
                bindVariableService.clear();
            }
            assertPartitions("price_1h", """
                    name\tisParquet\treadOnly
                    2024-01-01\ttrue\tfalse
                    2024-01-02\tfalse\tfalse
                    2024-01-03\tfalse\tfalse
                    2024-01-04\tfalse\tfalse
                    """);
            assertViewRows("price_1h", FOUR_DAYS);
        });
    }

    @Test
    public void testConvertReadOnlyContextRefused() throws Exception {
        assertMemoryLeak(() -> {
            createBaseAndView();
            try (SqlExecutionContext readOnly = new SqlExecutionContextImpl(engine, 1).with(ReadOnlySecurityContext.INSTANCE)) {
                for (String[] sqlAndToken : new String[][]{
                        {"ALTER MATERIALIZED VIEW price_1h CONVERT PARTITION TO PARQUET LIST '2024-01-01'", "PARQUET"},
                        {"ALTER MATERIALIZED VIEW price_1h CONVERT PARTITION TO NATIVE WHERE ts < '2024-01-02'", "NATIVE"},
                        {"ALTER MATERIALIZED VIEW price_1h SET FORMAT PARQUET", "FORMAT"}
                }) {
                    final String sql = sqlAndToken[0];
                    try {
                        execute(sql, readOnly);
                        Assert.fail("a read-only context must not change the view's format: " + sql);
                    } catch (CairoException e) {
                        Assert.assertTrue(sql, e.isAuthorizationError());
                        TestUtils.assertContains(e.getFlyweightMessage(), "Write permission denied");
                        Assert.assertEquals(sql, sql.indexOf(sqlAndToken[1]), e.getPosition());
                    }
                }
            }
            drainWalQueue();
            assertTableFormat("price_1h", TableUtils.TABLE_FORMAT_NATIVE);
            assertPartitions("price_1h", """
                    name\tisParquet\treadOnly
                    2024-01-01\tfalse\tfalse
                    2024-01-02\tfalse\tfalse
                    2024-01-03\tfalse\tfalse
                    2024-01-04\tfalse\tfalse
                    """);
        });
    }

    @Test
    public void testConvertSealedPartitionToNativeRefused() throws Exception {
        // A sealed Parquet partition never goes back to native: the statement fails before it reaches the view's WAL.
        assertMemoryLeak(() -> {
            createBaseAndView();
            execute("ALTER MATERIALIZED VIEW price_1h CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-02'");
            drainWalQueue();
            seal("price_1h", "2024-01-01");
            final long viewTxns = walTxnCount("price_1h");
            final String message = "cannot convert parquet partition to native, partition is read-only [table=price_1h, partition=2024-01-01]";
            final String list = "ALTER MATERIALIZED VIEW price_1h CONVERT PARTITION TO NATIVE LIST '2024-01-02', '2024-01-01'";
            assertError(list, "'2024-01-01'", message);
            final String where = "ALTER MATERIALIZED VIEW price_1h CONVERT PARTITION TO NATIVE WHERE ts < '2024-01-03'";
            // the position of the filter, as ALTER TABLE's
            assertError(where, "ts <", message);
            drainWalQueue();
            Assert.assertEquals(viewTxns, walTxnCount("price_1h"));
            assertPartitions("price_1h", """
                    name\tisParquet\treadOnly
                    2024-01-01\ttrue\ttrue
                    2024-01-02\ttrue\tfalse
                    2024-01-03\tfalse\tfalse
                    2024-01-04\tfalse\tfalse
                    """);
            assertViewRows("price_1h", FOUR_DAYS);
        });
    }

    @Test
    public void testConvertSealedPartitionToParquetKeepsItSealed() throws Exception {
        // A sealed native partition converts to Parquet and stays read-only, and refreshes keep leaving it alone.
        assertMemoryLeak(() -> {
            createBaseAndView();
            seal("price_1h", "2024-01-02");
            execute("ALTER MATERIALIZED VIEW price_1h CONVERT PARTITION TO PARQUET LIST '2024-01-02'");
            drainWalQueue();
            assertPartitions("price_1h", """
                    name\tisParquet\treadOnly
                    2024-01-01\tfalse\tfalse
                    2024-01-02\ttrue\ttrue
                    2024-01-03\tfalse\tfalse
                    2024-01-04\tfalse\tfalse
                    """);
            assertViewRows("price_1h", FOUR_DAYS);

            execute("INSERT INTO base VALUES ('b', 22.0, '2024-01-02T00:20:00.000000Z'), ('c', 33.0, '2024-01-03T00:20:00.000000Z')");
            drainWalAndMatViewQueues();
            assertViewRows("price_1h", """
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    2024-01-03T00:00:00.000000Z\tc\t33.0
                    2024-01-04T00:00:00.000000Z\td\t4.0
                    """);
            assertNotSuspended("price_1h");
            assertViewValid("price_1h");
            assertViewCaughtUp("price_1h");
        });
    }

    @Test
    public void testConvertToNativeRacingSealIsSkipped() throws Exception {
        // A seal of 2024-01-02 waits in the view's WAL when CONVERT TO NATIVE compiles, so the statement's check sees
        // a writable partition, and the seal applies before the statement. The apply converts 2024-01-01, refuses the
        // sealed 2024-01-02 and skips the rest of the statement, as every node that applies the view's WAL does,
        // instead of suspending the view's WAL.
        assertMemoryLeak(() -> {
            createBaseAndView();
            execute("ALTER MATERIALIZED VIEW price_1h CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-02'");
            drainWalQueue();
            appendSeal("price_1h", "2024-01-02");
            execute("ALTER MATERIALIZED VIEW price_1h CONVERT PARTITION TO NATIVE LIST '2024-01-01', '2024-01-02'");
            drainWalQueue();
            assertNotSuspended("price_1h");
            assertQuery("SELECT writerTxn = sequencerTxn applied FROM wal_tables() WHERE name = 'price_1h'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("applied\ntrue\n");
            assertPartitions("price_1h", """
                    name\tisParquet\treadOnly
                    2024-01-01\tfalse\tfalse
                    2024-01-02\ttrue\ttrue
                    2024-01-03\tfalse\tfalse
                    2024-01-04\tfalse\tfalse
                    """);
            assertViewRows("price_1h", FOUR_DAYS);

            // the view's WAL goes on
            execute("INSERT INTO base VALUES ('a', 11.0, '2024-01-01T00:20:00.000000Z'), ('c', 33.0, '2024-01-03T00:20:00.000000Z')");
            drainWalAndMatViewQueues();
            assertViewRows("price_1h", """
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t11.0
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    2024-01-03T00:00:00.000000Z\tc\t33.0
                    2024-01-04T00:00:00.000000Z\td\t4.0
                    """);
            assertViewValid("price_1h");
            assertViewCaughtUp("price_1h");
        });
    }

    @Test
    public void testCreateFormatClauses() throws Exception {
        // FORMAT sits after the partitioning and TTL clauses and before EXPIRE ROWS, and SHOW CREATE prints it there.
        // Without PARTITION BY, it applies to the partitioning the view derives from its SAMPLE BY. FORMAT NATIVE is
        // the default, which SHOW CREATE leaves out.
        assertMemoryLeak(() -> {
            createBase();
            execute("CREATE MATERIALIZED VIEW v_ttl AS (" + VIEW_SQL + ") PARTITION BY DAY TTL 3 DAYS FORMAT PARQUET");
            assertTableFormat("v_ttl", TableUtils.TABLE_FORMAT_PARQUET);
            assertShowCreate("v_ttl", VIEW_SQL, " PARTITION BY DAY TTL 3 DAYS FORMAT PARQUET;");

            final String passthroughSql = "SELECT ts, sym, price FROM base";
            execute("CREATE MATERIALIZED VIEW v_expire AS (" + passthroughSql + ") PARTITION BY DAY FORMAT PARQUET EXPIRE ROWS WHEN price < 0");
            assertTableFormat("v_expire", TableUtils.TABLE_FORMAT_PARQUET);
            assertShowCreate("v_expire", passthroughSql, " PARTITION BY DAY FORMAT PARQUET EXPIRE ROWS WHEN price < 0;");

            execute("CREATE MATERIALIZED VIEW v_derived AS (" + VIEW_SQL + ") FORMAT PARQUET");
            assertTableFormat("v_derived", TableUtils.TABLE_FORMAT_PARQUET);
            assertShowCreate("v_derived", VIEW_SQL, " PARTITION BY MONTH FORMAT PARQUET;");

            execute("create materialized view v_native as (" + VIEW_SQL + ") partition by day format native");
            assertTableFormat("v_native", TableUtils.TABLE_FORMAT_NATIVE);
            assertShowCreate("v_native", VIEW_SQL, " PARTITION BY DAY;");

            insertFourDays();
            drainWalAndMatViewQueues();
            for (String view : new String[]{"v_ttl", "v_expire", "v_derived", "v_native"}) {
                final String isParquet = view.equals("v_native") ? "false" : "true";
                assertQuery("SELECT DISTINCT isParquet FROM table_partitions('" + view + "')")
                        .noLeakCheck()
                        .expectSize()
                        .returns("isParquet\n" + isParquet + "\n");
            }
        });
    }

    @Test
    public void testCreateFormatErrors() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            final String prefix = "CREATE MATERIALIZED VIEW v AS (" + VIEW_SQL + ") PARTITION BY DAY";
            assertError(prefix + " FORMAT", null, "'parquet' or 'native' expected");
            assertError(prefix + " FORMAT foo", "foo", "'parquet' or 'native' expected");
            assertError(prefix + " FORMAT 'parquet'", "'parquet'", "'parquet' or 'native' expected");
            assertError(prefix + " FORMAT PARQUET FORMAT NATIVE", "FORMAT NATIVE", "duplicate FORMAT clause");
            assertError(prefix + " FORMAT PARQUET TTL 3 DAYS", "TTL", "unexpected token [TTL]");
            assertError(prefix + " FORMAT PARQUET WAL", "WAL", "unexpected token [WAL]");
            assertError("CREATE MATERIALIZED VIEW v AS (" + VIEW_SQL + ") FORMAT PARQUET PARTITION BY DAY", "PARTITION", "unexpected token [PARTITION]");
            Assert.assertNull(engine.getTableTokenIfExists("v"));
        });
    }

    @Test
    public void testCreateFormatParquet() throws Exception {
        // Every partition of a FORMAT PARQUET view is born in Parquet, and refreshes write their replace commits into
        // them. SHOW CREATE prints the clause, and its statement creates a view of the same format.
        assertMemoryLeak(() -> {
            createBase();
            execute("CREATE MATERIALIZED VIEW price_1h AS (" + VIEW_SQL + ") PARTITION BY DAY FORMAT PARQUET");
            assertTableFormat("price_1h", TableUtils.TABLE_FORMAT_PARQUET);
            insertFourDays();
            drainWalAndMatViewQueues();
            assertViewRows("price_1h", FOUR_DAYS);
            assertPartitions("price_1h", """
                    name\tisParquet\treadOnly
                    2024-01-01\ttrue\tfalse
                    2024-01-02\ttrue\tfalse
                    2024-01-03\ttrue\tfalse
                    2024-01-04\ttrue\tfalse
                    """);

            execute("""
                    INSERT INTO base VALUES
                    ('b', 22.0, '2024-01-02T00:20:00.000000Z'),
                    ('d', 44.0, '2024-01-04T00:20:00.000000Z'),
                    ('e', 5.0, '2024-01-05T00:10:00.000000Z')
                    """);
            drainWalAndMatViewQueues();
            assertViewRows("price_1h", """
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-02T00:00:00.000000Z\tb\t22.0
                    2024-01-03T00:00:00.000000Z\tc\t3.0
                    2024-01-04T00:00:00.000000Z\td\t44.0
                    2024-01-05T00:00:00.000000Z\te\t5.0
                    """);
            assertPartitions("price_1h", """
                    name\tisParquet\treadOnly
                    2024-01-01\ttrue\tfalse
                    2024-01-02\ttrue\tfalse
                    2024-01-03\ttrue\tfalse
                    2024-01-04\ttrue\tfalse
                    2024-01-05\ttrue\tfalse
                    """);
            assertViewMatchesQuery();
            assertViewValid("price_1h");
            assertViewCaughtUp("price_1h");

            final String ddl = """
                    CREATE MATERIALIZED VIEW 'price_1h' WITH BASE 'base' REFRESH IMMEDIATE AS (
                    SELECT ts, sym, last(price) AS price FROM base SAMPLE BY 1h
                    ) PARTITION BY DAY FORMAT PARQUET;
                    """;
            assertQuery("SHOW CREATE MATERIALIZED VIEW price_1h").noLeakCheck().noRandomAccess().returns("ddl\n" + ddl);
            execute(ddl.replace("'price_1h'", "'price_1h_replay'"));
            drainWalAndMatViewQueues();
            assertQuery("SHOW CREATE MATERIALIZED VIEW price_1h_replay")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("ddl\n" + ddl.replace("'price_1h'", "'price_1h_replay'"));
            assertSqlEquals("price_1h_replay ORDER BY ts, sym", "price_1h ORDER BY ts, sym");
            assertQuery("SELECT DISTINCT isParquet FROM table_partitions('price_1h_replay')")
                    .noLeakCheck()
                    .expectSize()
                    .returns("isParquet\ntrue\n");
        });
    }

    @Test
    public void testFormatParquetEveryColumnType() throws Exception {
        // Every column type a view holds, in a SAMPLE BY view with last() of each column and in a passthrough view,
        // which holds BINARY too. Both are FORMAT PARQUET with row groups of 4 rows, so each partition spans several
        // row groups. Late rows into a past day, new buckets in its middle and rows at the tail reach the views as
        // replace commits into those row groups, and so do late rows into a day the views converted to native and
        // back. Each value class of each type passes through: NULL, zero or empty, the smallest and the largest
        // value, and another one. Both views equal their SQL over the base throughout.
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4);
        assertMemoryLeak(() -> {
            final StringBuilder ddl = new StringBuilder("CREATE TABLE base (k SYMBOL, v INT");
            final StringBuilder lastSql = new StringBuilder("SELECT ts, k");
            for (int c = 0; c < EVERY_TYPE_VALUES.length; c++) {
                final String column = EVERY_TYPE_VALUES[c][0];
                ddl.append(", ").append(column).append(' ').append(EVERY_TYPE_VALUES[c][1]);
                if (!"BINARY".equals(EVERY_TYPE_VALUES[c][1])) {
                    lastSql.append(", last(").append(column).append(") AS ").append(column);
                }
            }
            ddl.append(", ts ").append(tsType()).append(") TIMESTAMP(ts) PARTITION BY DAY WAL");
            lastSql.append(", count() AS n FROM base SAMPLE BY 1h");
            execute(ddl);
            execute("CREATE MATERIALIZED VIEW last_1h AS (" + lastSql + ") PARTITION BY DAY FORMAT PARQUET");
            execute("CREATE MATERIALIZED VIEW pass AS (SELECT * FROM base) PARTITION BY DAY FORMAT PARQUET");

            // 2024-01-01 to 2024-01-03: 4 hours of 2 keys a day, 2 rows per hour and key
            final StringBuilder rows = new StringBuilder();
            int v = 0;
            for (int day = 1; day <= 3; day++) {
                for (int hour = 0; hour < 4; hour++) {
                    for (int key = 0; key < 2; key++) {
                        for (int minute = 10; minute <= 20; minute += 10) {
                            appendEveryTypeRow(rows, "k" + key, v++, day, hour, minute);
                        }
                    }
                }
            }
            insertEveryTypeRows(rows);
            drainWalAndMatViewQueues();
            assertEveryTypeViews(lastSql, v);
            // a day of the SAMPLE BY view holds 8 rows, and of the passthrough view 16
            for (int partitionIndex = 0; partitionIndex < 3; partitionIndex++) {
                Assert.assertEquals(2, ParquetCommitTestUtils.parquetRowGroupCount(engine, "last_1h", partitionIndex));
                Assert.assertEquals(4, ParquetCommitTestUtils.parquetRowGroupCount(engine, "pass", partitionIndex));
            }

            // late rows into the buckets of 2024-01-02 that sit in its first and its last row group, a key that is
            // new in a bucket of its first row group, and rows into the last bucket of 2024-01-03 and past it
            rows.setLength(0);
            appendEveryTypeRow(rows, "k0", v++, 2, 0, 30);
            appendEveryTypeRow(rows, "k2", v++, 2, 0, 40);
            appendEveryTypeRow(rows, "k1", v++, 2, 3, 30);
            appendEveryTypeRow(rows, "k1", v++, 3, 3, 30);
            appendEveryTypeRow(rows, "k0", v++, 3, 5, 10);
            insertEveryTypeRows(rows);
            drainWalAndMatViewQueues();
            assertEveryTypeViews(lastSql, v);

            // 2024-01-02 to native, late rows into it, and back to Parquet, and late rows again
            for (String format : new String[]{"NATIVE", "PARQUET"}) {
                execute("ALTER MATERIALIZED VIEW last_1h CONVERT PARTITION TO " + format + " LIST '2024-01-02'");
                execute("ALTER MATERIALIZED VIEW pass CONVERT PARTITION TO " + format + " LIST '2024-01-02'");
                drainWalQueue();
                assertEveryTypeViews(lastSql, v);
                rows.setLength(0);
                appendEveryTypeRow(rows, "k0", v++, 2, 1, 40);
                appendEveryTypeRow(rows, "k1", v++, 2, 2, 40);
                appendEveryTypeRow(rows, "k2", v++, 2, 2, 50);
                insertEveryTypeRows(rows);
                drainWalAndMatViewQueues();
                assertEveryTypeViews(lastSql, v);
                final String partitions = """
                        name\tisParquet\treadOnly
                        2024-01-01\ttrue\tfalse
                        2024-01-02\t%s\tfalse
                        2024-01-03\ttrue\tfalse
                        """.formatted("PARQUET".equals(format));
                assertPartitions("last_1h", partitions);
                assertPartitions("pass", partitions);
            }
            assertViewValid("last_1h");
            assertViewValid("pass");
            assertViewCaughtUp("last_1h");
            assertViewCaughtUp("pass");
            assertNotSuspended("last_1h");
            assertNotSuspended("pass");
        });
    }

    @Test
    public void testFormatParquetExpireRowsCleanup() throws Exception {
        // The row expiry cleanup compacts a partly expired Parquet partition and reclaims a fully expired one with
        // replace commits, and leaves the active partition alone.
        assertMemoryLeak(() -> {
            createBase();
            execute("CREATE MATERIALIZED VIEW v AS (SELECT ts, sym, price FROM base) PARTITION BY DAY FORMAT PARQUET EXPIRE ROWS WHEN price < 0");
            execute("""
                    INSERT INTO base VALUES
                    ('a', -1.0, '2024-01-01T01:00:00.000000Z'), ('a', 1.0, '2024-01-01T02:00:00.000000Z'),
                    ('b', -2.0, '2024-01-02T01:00:00.000000Z'), ('b', -3.0, '2024-01-02T02:00:00.000000Z'),
                    ('c', -4.0, '2024-01-03T01:00:00.000000Z'), ('c', 3.0, '2024-01-03T02:00:00.000000Z')
                    """);
            drainWalAndMatViewQueues();
            final String partitionsSql = "SELECT name, numRows, isParquet FROM table_partitions('v') ORDER BY name";
            assertQuery(partitionsSql).noLeakCheck().expectSize().returns("""
                    name\tnumRows\tisParquet
                    2024-01-01\t2\ttrue
                    2024-01-02\t2\ttrue
                    2024-01-03\t2\ttrue
                    """);

            runRowExpiryCleanup("v", true);
            assertQuery(partitionsSql).noLeakCheck().expectSize().returns("""
                    name\tnumRows\tisParquet
                    2024-01-01\t1\ttrue
                    2024-01-03\t2\ttrue
                    """);
            // the next sweep finds nothing to do
            runRowExpiryCleanup("v", false);
            assertNotSuspended("v");
            assertQuery("v ORDER BY ts").timestamp("ts").noLeakCheck().returns(replaceTs("""
                    ts\tsym\tprice
                    2024-01-01T02:00:00.000000Z\ta\t1.0
                    2024-01-03T02:00:00.000000Z\tc\t3.0
                    """));

            // a later refresh writes into the compacted partition
            execute("INSERT INTO base VALUES ('a', 2.0, '2024-01-01T03:00:00.000000Z')");
            drainWalAndMatViewQueues();
            assertQuery("v ORDER BY ts").timestamp("ts").noLeakCheck().returns(replaceTs("""
                    ts\tsym\tprice
                    2024-01-01T02:00:00.000000Z\ta\t1.0
                    2024-01-01T03:00:00.000000Z\ta\t2.0
                    2024-01-03T02:00:00.000000Z\tc\t3.0
                    """));
            assertViewValid("v");
        });
    }

    @Test
    public void testFormatParquetFullRefresh() throws Exception {
        // A full refresh truncates a FORMAT PARQUET view and rebuilds it in Parquet partitions, without the rows of
        // the days the base no longer holds.
        assertMemoryLeak(() -> {
            createBase();
            execute("CREATE MATERIALIZED VIEW price_1h AS (" + VIEW_SQL + ") PARTITION BY DAY FORMAT PARQUET");
            insertFourDays();
            drainWalAndMatViewQueues();
            execute("ALTER TABLE base DROP PARTITION LIST '2024-01-01'");
            drainWalAndMatViewQueues();
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainWalAndMatViewQueues();
            assertViewRows("price_1h", """
                    ts\tsym\tprice
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    2024-01-03T00:00:00.000000Z\tc\t3.0
                    2024-01-04T00:00:00.000000Z\td\t4.0
                    """);
            assertPartitions("price_1h", """
                    name\tisParquet\treadOnly
                    2024-01-02\ttrue\tfalse
                    2024-01-03\ttrue\tfalse
                    2024-01-04\ttrue\tfalse
                    """);
            assertViewValid("price_1h");
        });
    }

    @Test
    public void testFormatParquetIndexedSymbol() throws Exception {
        // A FORMAT PARQUET view with an indexed SYMBOL column: each refresh commit into a Parquet partition rebuilds
        // its index, and filters on the column read the refreshed rows.
        assertMemoryLeak(() -> {
            createBase();
            execute("CREATE MATERIALIZED VIEW price_1h AS (" + VIEW_SQL + "), INDEX (sym) PARTITION BY DAY FORMAT PARQUET");
            insertFourDays();
            execute("INSERT INTO base VALUES ('b', 5.0, '2024-01-01T05:10:00.000000Z')");
            drainWalAndMatViewQueues();
            execute("INSERT INTO base VALUES ('b', 55.0, '2024-01-01T05:20:00.000000Z'), ('b', 6.0, '2024-01-03T06:10:00.000000Z')");
            drainWalAndMatViewQueues();
            assertQuery("price_1h WHERE sym = 'b' ORDER BY ts").timestamp("ts").noLeakCheck().returns(replaceTs("""
                    ts\tsym\tprice
                    2024-01-01T05:00:00.000000Z\tb\t55.0
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    2024-01-03T06:00:00.000000Z\tb\t6.0
                    """));
            assertSqlEquals("price_1h WHERE sym = 'b' ORDER BY ts", "(" + VIEW_SQL + ") WHERE sym = 'b' ORDER BY ts");
            assertQuery("SELECT DISTINCT isParquet FROM table_partitions('price_1h')")
                    .noLeakCheck()
                    .expectSize()
                    .returns("isParquet\ntrue\n");
            assertViewValid("price_1h");
        });
    }

    @Test
    public void testFormatParquetPeriodView() throws Exception {
        // A period view refreshes the complete periods, here all four days at a clock on 2024-01-05, into Parquet
        // partitions.
        assertMemoryLeak(() -> {
            currentMicros = parseFloorPartialTimestamp("2024-01-05T12:00:00.000000Z");
            createBase();
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH IMMEDIATE PERIOD (LENGTH 1d) AS (" + VIEW_SQL + ") PARTITION BY DAY FORMAT PARQUET");
            insertFourDays();
            execute("INSERT INTO base VALUES ('e', 5.0, '2024-01-05T00:10:00.000000Z')");
            drainWalAndMatViewQueues();
            assertViewRows("price_1h", FOUR_DAYS);
            execute("INSERT INTO base VALUES ('c', 33.0, '2024-01-03T00:20:00.000000Z')");
            drainWalAndMatViewQueues();
            assertViewRows("price_1h", """
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    2024-01-03T00:00:00.000000Z\tc\t33.0
                    2024-01-04T00:00:00.000000Z\td\t4.0
                    """);
            assertPartitions("price_1h", """
                    name\tisParquet\treadOnly
                    2024-01-01\ttrue\tfalse
                    2024-01-02\ttrue\tfalse
                    2024-01-03\ttrue\tfalse
                    2024-01-04\ttrue\tfalse
                    """);
            assertViewValid("price_1h");
        });
    }

    @Test
    public void testFormatSurvivesRebaseAndRestart() throws Exception {
        // The format lives in the view's _meta: a REBASE WAL, which resets the metadata version of the cloned _meta,
        // and a restart keep it, whether CREATE or ALTER set it.
        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
        assertMemoryLeak(() -> {
            createBase();
            execute("CREATE MATERIALIZED VIEW created_1h AS (" + VIEW_SQL + ") PARTITION BY DAY FORMAT PARQUET");
            execute("CREATE MATERIALIZED VIEW altered_1h AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("ALTER MATERIALIZED VIEW altered_1h SET FORMAT PARQUET");
            insertFourDays();
            drainWalAndMatViewQueues();
            for (String view : new String[]{"created_1h", "altered_1h"}) {
                execute("ALTER MATERIALIZED VIEW " + view + " SUSPEND WAL");
                execute("ALTER MATERIALIZED VIEW " + view + " REBASE WAL");
            }
            drainWalQueue();
            for (String view : new String[]{"created_1h", "altered_1h"}) {
                assertTableFormat(view, TableUtils.TABLE_FORMAT_PARQUET);
                assertShowCreate(view, VIEW_SQL, " PARTITION BY DAY FORMAT PARQUET;");
            }
            engine.releaseInactive();
            engine.releaseAllWriters();

            try (
                    CairoEngine restarted = new CairoEngine(configuration);
                    SqlExecutionContext restartedContext = TestUtils.createSqlExecutionCtx(restarted)
            ) {
                restarted.load();
                restarted.buildViewGraphs();
                for (String view : new String[]{"created_1h", "altered_1h"}) {
                    try (TableMetadata metadata = restarted.getTableMetadata(restarted.verifyTableName(view))) {
                        Assert.assertEquals(TableUtils.TABLE_FORMAT_PARQUET, metadata.getTableFormat());
                    }
                    assertQuery("SHOW CREATE MATERIALIZED VIEW " + view)
                            .withEngine(restarted)
                            .withContext(restartedContext)
                            .noLeakCheck()
                            .noRandomAccess()
                            .returns(showCreate(view, VIEW_SQL, " PARTITION BY DAY FORMAT PARQUET;"));
                }
            }
        });
    }

    @Test
    public void testShowCreateDatabaseKeepsFormat() throws Exception {
        // SHOW CREATE DATABASE dumps each view with the statement of SHOW CREATE MATERIALIZED VIEW, FORMAT PARQUET
        // included, whether CREATE or ALTER set it. The dump's statements create views of the same formats.
        assertMemoryLeak(() -> {
            createBase();
            execute("CREATE MATERIALIZED VIEW altered_1h AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("ALTER MATERIALIZED VIEW altered_1h SET FORMAT PARQUET");
            execute("CREATE MATERIALIZED VIEW created_1h AS (" + VIEW_SQL + ") PARTITION BY DAY FORMAT PARQUET");
            execute("CREATE MATERIALIZED VIEW native_1h AS (" + VIEW_SQL + ") PARTITION BY DAY");
            drainWalQueue();
            final String[] viewNames = {"altered_1h", "created_1h", "native_1h"};
            final String[] clauses = {" PARTITION BY DAY FORMAT PARQUET;", " PARTITION BY DAY FORMAT PARQUET;", " PARTITION BY DAY;"};
            final StringBuilder expected = new StringBuilder("ddl\n");
            for (int i = 0; i < viewNames.length; i++) {
                expected.append(showCreate(viewNames[i], VIEW_SQL, clauses[i]).substring("ddl\n".length()));
            }
            final String dumpSql = "SHOW CREATE DATABASE INCLUDE (MATERIALIZED_VIEWS)";
            assertQuery(dumpSql).noLeakCheck().noRandomAccess().returns(expected.toString());

            final ObjList<String> statements = new ObjList<>();
            try (
                    RecordCursorFactory factory = select(dumpSql);
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                while (cursor.hasNext()) {
                    statements.add(cursor.getRecord().getVarcharA(0).toString());
                }
            }
            Assert.assertEquals(viewNames.length, statements.size());
            for (String viewName : viewNames) {
                execute("DROP MATERIALIZED VIEW " + viewName);
            }
            for (int i = 0, n = statements.size(); i < n; i++) {
                execute(statements.getQuick(i));
            }
            drainWalQueue();
            assertTableFormat("altered_1h", TableUtils.TABLE_FORMAT_PARQUET);
            assertTableFormat("created_1h", TableUtils.TABLE_FORMAT_PARQUET);
            assertTableFormat("native_1h", TableUtils.TABLE_FORMAT_NATIVE);
            assertQuery(dumpSql).noLeakCheck().noRandomAccess().returns(expected.toString());
        });
    }

    @Test
    public void testValidationOnlyReportsErrors() throws Exception {
        // A validation-only compile, which the web console's syntax check runs, refuses what execution refuses, with
        // the same message at the same position: the grammar, a filter on a column other than the designated
        // timestamp, a bloom filter on a column the view lacks, and CONVERT TO NATIVE of a sealed partition. Neither
        // the compile nor the execution reaches the view's WAL or creates a view.
        assertMemoryLeak(() -> {
            createBaseAndView();
            execute("ALTER MATERIALIZED VIEW price_1h CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-02'");
            drainWalQueue();
            seal("price_1h", "2024-01-01");
            final long viewTxns = walTxnCount("price_1h");
            final String sealedMessage = "cannot convert parquet partition to native, partition is read-only [table=price_1h, partition=2024-01-01]";
            final String convert = "ALTER MATERIALIZED VIEW price_1h CONVERT PARTITION TO ";
            final String create = "CREATE MATERIALIZED VIEW v AS (" + VIEW_SQL + ") PARTITION BY DAY";
            for (String[] sqlTokenMessage : new String[][]{
                    {convert + "NATIVE LIST '2024-01-02', '2024-01-01'", "'2024-01-01'", sealedMessage},
                    {convert + "NATIVE WHERE ts < '2024-01-03'", "ts <", sealedMessage},
                    {convert + "foo LIST '2024-01-03'", "foo", "'parquet' or 'native' expected"},
                    {convert + "PARQUET foo", "foo", "'list' or 'where' expected"},
                    {convert + "PARQUET LIST '2024-01-no'", "'2024-01-no'", "'yyyy-MM-dd' expected, found [ts=2024-01-no]"},
                    {convert + "PARQUET WHERE sym = 'a'", "sym", "Invalid column: sym"},
                    {convert + "PARQUET LIST '2024-01-03' WITH (bloom_filter_columns = 'nope')", "'nope'", "bloom_filter_columns contains non-existent column: nope"},
                    {"ALTER MATERIALIZED VIEW price_1h SET FORMAT foo", "foo", "'parquet' or 'native' expected"},
                    {"ALTER MATERIALIZED VIEW price_1h SET FORMAT", null, "'parquet' or 'native' expected"},
                    {create + " FORMAT foo", "foo", "'parquet' or 'native' expected"},
                    {create + " FORMAT PARQUET FORMAT NATIVE", "FORMAT NATIVE", "duplicate FORMAT clause"},
                    {create + " FORMAT PARQUET TTL 3 DAYS", "TTL", "unexpected token [TTL]"},
                    {"CREATE MATERIALIZED VIEW v AS (" + VIEW_SQL + ") FORMAT PARQUET PARTITION BY DAY", "PARTITION", "unexpected token [PARTITION]"}
            }) {
                assertValidationOnlyError(sqlTokenMessage[0], sqlTokenMessage[1], sqlTokenMessage[2]);
                assertError(sqlTokenMessage[0], sqlTokenMessage[1], sqlTokenMessage[2]);
            }
            drainWalAndMatViewQueues();
            Assert.assertEquals(viewTxns, walTxnCount("price_1h"));
            Assert.assertNull(engine.getTableTokenIfExists("v"));
            assertTableFormat("price_1h", TableUtils.TABLE_FORMAT_NATIVE);
            assertPartitions("price_1h", """
                    name\tisParquet\treadOnly
                    2024-01-01\ttrue\ttrue
                    2024-01-02\ttrue\tfalse
                    2024-01-03\tfalse\tfalse
                    2024-01-04\tfalse\tfalse
                    """);
            assertViewRows("price_1h", FOUR_DAYS);
        });
    }

    @Test
    public void testValidationOnlyWritesNothing() throws Exception {
        // A validation-only compile, which the web console's syntax check runs, of CONVERT PARTITION both ways, by LIST
        // and by WHERE, of SET FORMAT both ways, and of CREATE ... FORMAT PARQUET reports the statement's type and
        // writes nothing: the views' WALs get no transaction, no partition changes format, each view's next partition
        // is born in the format the view had, and no view is created. The same CREATE then executes.
        assertMemoryLeak(() -> {
            createBaseAndView();
            execute("CREATE MATERIALIZED VIEW parquet_1h AS (" + VIEW_SQL + ") PARTITION BY DAY FORMAT PARQUET");
            execute("ALTER MATERIALIZED VIEW price_1h CONVERT PARTITION TO PARQUET LIST '2024-01-02'");
            drainWalAndMatViewQueues();
            final String nativePartitions = """
                    name\tisParquet\treadOnly
                    2024-01-01\tfalse\tfalse
                    2024-01-02\ttrue\tfalse
                    2024-01-03\tfalse\tfalse
                    2024-01-04\tfalse\tfalse
                    """;
            final String parquetPartitions = """
                    name\tisParquet\treadOnly
                    2024-01-01\ttrue\tfalse
                    2024-01-02\ttrue\tfalse
                    2024-01-03\ttrue\tfalse
                    2024-01-04\ttrue\tfalse
                    """;
            assertPartitions("price_1h", nativePartitions);
            assertPartitions("parquet_1h", parquetPartitions);
            final long nativeViewTxns = walTxnCount("price_1h");
            final long parquetViewTxns = walTxnCount("parquet_1h");

            for (String sql : new String[]{
                    "ALTER MATERIALIZED VIEW price_1h CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-03'",
                    "ALTER MATERIALIZED VIEW price_1h CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02' WITH (bloom_filter_columns = 'sym', fpp = '0.05')",
                    "ALTER MATERIALIZED VIEW price_1h CONVERT PARTITION TO NATIVE LIST '2024-01-02'",
                    "ALTER MATERIALIZED VIEW price_1h CONVERT PARTITION TO NATIVE WHERE ts > '2024-01-01'",
                    "ALTER MATERIALIZED VIEW parquet_1h CONVERT PARTITION TO NATIVE WHERE ts >= '2024-01-01'",
                    "ALTER MATERIALIZED VIEW price_1h SET FORMAT PARQUET",
                    "ALTER MATERIALIZED VIEW parquet_1h SET FORMAT NATIVE"
            }) {
                Assert.assertEquals(sql, CompiledQuery.ALTER, compileValidationOnly(sql));
            }
            final String createSql = "CREATE MATERIALIZED VIEW price_1d AS (" + VIEW_SQL.replace("1h", "1d") + ") PARTITION BY MONTH FORMAT PARQUET";
            Assert.assertEquals(CompiledQuery.CREATE_MAT_VIEW, compileValidationOnly(createSql));
            Assert.assertTrue(engine.getMatViewStateStore().isRefreshQueueEmpty());
            Assert.assertNull(engine.getTableTokenIfExists("price_1d"));

            drainWalAndMatViewQueues();
            Assert.assertEquals(nativeViewTxns, walTxnCount("price_1h"));
            Assert.assertEquals(parquetViewTxns, walTxnCount("parquet_1h"));
            assertTableFormat("price_1h", TableUtils.TABLE_FORMAT_NATIVE);
            assertTableFormat("parquet_1h", TableUtils.TABLE_FORMAT_PARQUET);
            assertShowCreate("price_1h", VIEW_SQL, " PARTITION BY DAY;");
            assertShowCreate("parquet_1h", VIEW_SQL, " PARTITION BY DAY FORMAT PARQUET;");
            assertPartitions("price_1h", nativePartitions);
            assertPartitions("parquet_1h", parquetPartitions);

            execute("INSERT INTO base VALUES ('e', 5.0, '2024-01-05T00:10:00.000000Z')");
            drainWalAndMatViewQueues();
            assertPartitions("price_1h", nativePartitions + "2024-01-05\tfalse\tfalse\n");
            assertPartitions("parquet_1h", parquetPartitions + "2024-01-05\ttrue\tfalse\n");
            assertSqlEquals("parquet_1h ORDER BY ts, sym", "price_1h ORDER BY ts, sym");
            assertViewMatchesQuery();
            assertViewValid("price_1h");
            assertViewValid("parquet_1h");

            execute(createSql);
            drainWalAndMatViewQueues();
            assertTableFormat("price_1d", TableUtils.TABLE_FORMAT_PARQUET);
            assertPartitions("price_1d", """
                    name\tisParquet\treadOnly
                    2024-01\ttrue\tfalse
                    """);
        });
    }

    // The engine's WalTxnTypeHandler: makes the partition at the event's timestamp read-only, and commits the change
    // with the event's seqTxn, as Enterprise's PARTITION_SEAL does.
    private static int applySeal(byte walTxnType, TableWriter writer, WalEventCursor cursor, long seqTxn) {
        Assert.assertEquals(SEAL_TXN_TYPE, walTxnType);
        final long partitionTimestamp = Unsafe.getLong(cursor.getUnknownInfo().getPayloadAddr());
        final TxWriter txWriter = writer.getTxWriter();
        txWriter.setPartitionReadOnlyByTimestamp(partitionTimestamp, true);
        txWriter.bumpPartitionTableVersion();
        writer.commitSeqTxn(seqTxn);
        return 0;
    }

    // Asserts that the statement fails with the message at the first occurrence of offendingText, or at the end of
    // the statement when offendingText is null.
    private static void assertError(String sql, String offendingText, String message) throws Exception {
        final int position = offendingText != null ? sql.indexOf(offendingText) : sql.length();
        Assert.assertTrue(sql, position > -1);
        try {
            execute(sql);
            Assert.fail("the statement must fail: " + sql);
        } catch (SqlException e) {
            TestUtils.assertEquals(sql, message, e.getFlyweightMessage());
            Assert.assertEquals(sql, position, e.getPosition());
        }
    }

    // Row v of the base holds, in column c, the value class (v + c) % 5 of the column's type.
    private static void appendEveryTypeRow(StringBuilder rows, String key, int v, int day, int hour, int minute) {
        rows.append(rows.isEmpty() ? "\n(" : ",\n(").append('\'').append(key).append("', ").append(v);
        for (int c = 0; c < EVERY_TYPE_VALUES.length; c++) {
            rows.append(", ").append(EVERY_TYPE_VALUES[c][2 + (v + c) % 5]);
        }
        rows.append(", '2024-01-0").append(day).append('T')
                .append(hour < 10 ? "0" : "").append(hour).append(':').append(minute).append(":00.000000Z')");
    }

    private static void assertNotSuspended(String tableName) {
        Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName(tableName)));
    }

    private static void assertTableFormat(String tableName, int expectedFormat) {
        try (TableMetadata metadata = engine.getTableMetadata(engine.verifyTableName(tableName))) {
            Assert.assertEquals(expectedFormat, metadata.getTableFormat());
        }
    }

    // Asserts that a validation-only compile of the statement fails as assertError() expects its execution to fail.
    private static void assertValidationOnlyError(String sql, String offendingText, String message) {
        final int position = offendingText != null ? sql.indexOf(offendingText) : sql.length();
        Assert.assertTrue(sql, position > -1);
        try {
            compileValidationOnly(sql);
            Assert.fail("the validation-only compile must fail: " + sql);
        } catch (SqlException e) {
            TestUtils.assertEquals(sql, message, e.getFlyweightMessage());
            Assert.assertEquals(sql, position, e.getPosition());
        }
    }

    // Compiles the statement as the web console's syntax check does, and returns the type the compile reports.
    private static short compileValidationOnly(String sql) throws SqlException {
        final SqlExecutionContextImpl context = (SqlExecutionContextImpl) sqlExecutionContext;
        context.setValidationOnly(true);
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            return compiler.compile(sql, context).getType();
        } finally {
            context.setValidationOnly(false);
        }
    }

    private static void drainParentAndChild() {
        // a child view refreshes after its parent's refresh commit applies
        drainWalAndMatViewQueues();
        drainWalAndMatViewQueues();
    }

    private static void insertEveryTypeRows(StringBuilder rows) throws Exception {
        execute("INSERT INTO base VALUES" + rows);
    }

    private static void insertFourDays() throws Exception {
        execute("""
                INSERT INTO base VALUES
                ('a', 1.0, '2024-01-01T00:10:00.000000Z'),
                ('b', 2.0, '2024-01-02T00:10:00.000000Z'),
                ('c', 3.0, '2024-01-03T00:10:00.000000Z'),
                ('d', 4.0, '2024-01-04T00:10:00.000000Z')
                """);
    }

    // Runs one row expiry cleanup sweep of the view, applies what it wrote, and asserts whether it wrote anything.
    private static void runRowExpiryCleanup(String viewName, boolean isWorkExpected) {
        final TableToken viewToken = engine.verifyTableName(viewName);
        final String predicate;
        try (TableMetadata metadata = engine.getTableMetadata(viewToken)) {
            predicate = metadata.getExpiryPredicate();
        }
        try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
            Assert.assertEquals(isWorkExpected, job.cleanupTable(viewToken, predicate));
        }
        drainWalQueue();
    }

    // The SHOW CREATE output of an IMMEDIATE view over base with the given SQL and the given clauses after the SQL.
    private static String showCreate(String viewName, String viewSql, String clauses) {
        return "ddl\nCREATE MATERIALIZED VIEW '" + viewName + "' WITH BASE 'base' REFRESH IMMEDIATE AS (\n" + viewSql + "\n)" + clauses + "\n";
    }

    // Sequences a seal of the view's partition of the given day in the view's WAL, without applying it.
    private void appendSeal(String viewName, String day) {
        try (WalWriter walWriter = engine.getWalWriter(engine.verifyTableName(viewName))) {
            final long partitionTimestamp = ts(day);
            walWriter.appendCustomEvent(SEAL_TXN_TYPE, mem -> mem.putLong(partitionTimestamp));
        }
    }

    // Both views of testFormatParquetEveryColumnType() equal their SQL over a base of the given row count.
    private void assertEveryTypeViews(CharSequence lastSql, int baseRows) throws Exception {
        assertQuery("SELECT count() FROM pass").noLeakCheck().noRandomAccess().expectSize().returns("count\n" + baseRows + '\n');
        assertSqlEquals("pass ORDER BY ts, v", "base ORDER BY ts, v");
        assertSqlEquals("last_1h ORDER BY ts, k", "(" + lastSql + ") ORDER BY ts, k");
    }

    private void assertPartitions(String viewName, String expected) throws Exception {
        assertQuery("SELECT name, isParquet, readOnly FROM table_partitions('" + viewName + "') ORDER BY name")
                .noLeakCheck()
                .expectSize()
                .returns(expected);
    }

    // Asserts the SHOW CREATE statement of an IMMEDIATE view over base with the given SQL and the given clauses after
    // the SQL.
    private void assertShowCreate(String viewName, String viewSql, String clauses) throws Exception {
        assertQuery("SHOW CREATE MATERIALIZED VIEW " + viewName)
                .noLeakCheck()
                .noRandomAccess()
                .returns(showCreate(viewName, viewSql, clauses));
    }

    private void assertSqlEquals(String actual, String expected) throws Exception {
        TestUtils.assertSqlCursors(engine, sqlExecutionContext, expected, actual, LOG);
    }

    private void assertViewCaughtUp(String viewName) throws Exception {
        assertQuery("SELECT refresh_base_table_txn = base_table_txn AS caught_up FROM materialized_views() WHERE view_name = '" + viewName + "'")
                .noLeakCheck()
                .noRandomAccess()
                .returns("caught_up\ntrue\n");
    }

    // The view price_1h equals its query over the base.
    private void assertViewMatchesQuery() throws Exception {
        assertSqlEquals("price_1h ORDER BY ts, sym", "(" + VIEW_SQL + ") ORDER BY ts, sym");
    }

    private void assertViewRows(String viewName, String expected) throws Exception {
        assertQuery(viewName + " ORDER BY ts, sym").timestamp("ts").noLeakCheck().expectSize().returns(replaceTs(expected));
    }

    private void assertViewValid(String viewName) throws Exception {
        assertQuery("SELECT view_status, invalidation_reason FROM materialized_views() WHERE view_name = '" + viewName + "'")
                .noLeakCheck()
                .noRandomAccess()
                .returns("view_status\tinvalidation_reason\nvalid\t\n");
    }

    private void createBase() throws Exception {
        execute("CREATE TABLE base (sym SYMBOL, price DOUBLE, ts " + tsType() + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
    }

    // The base with a row on each of the days 2024-01-01 to 2024-01-04, and the native view price_1h over it,
    // refreshed.
    private void createBaseAndView() throws Exception {
        createBase();
        execute("CREATE MATERIALIZED VIEW price_1h AS (" + VIEW_SQL + ") PARTITION BY DAY");
        insertFourDays();
        drainWalAndMatViewQueues();
        assertViewRows("price_1h", FOUR_DAYS);
    }

    private String replaceTs(String expected) {
        return ColumnType.isTimestampMicro(timestampType.getTimestampType()) ? expected : expected.replace(".000000Z", ".000000000Z");
    }

    // Seals the view's partition of the given day through the view's WAL, and applies the seal.
    private void seal(String viewName, String day) throws Exception {
        appendSeal(viewName, day);
        drainWalQueue();
        assertQuery("SELECT readOnly FROM table_partitions('" + viewName + "') WHERE name = '" + day + "'")
                .noLeakCheck()
                .noRandomAccess()
                .returns("readOnly\ntrue\n");
    }

    private long ts(String day) {
        final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType.getTimestampType());
        try {
            return driver.parseFloorLiteral(day + "T00:00:00.000000Z");
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }

    private String tsType() {
        return ColumnType.isTimestampMicro(timestampType.getTimestampType()) ? "TIMESTAMP" : "TIMESTAMP_NS";
    }

    private long walTxnCount(String viewName) throws Exception {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            try (
                    RecordCursorFactory factory = compiler.compile("SELECT count() FROM wal_transactions('" + viewName + "')", sqlExecutionContext).getRecordCursorFactory();
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                Assert.assertTrue(cursor.hasNext());
                return cursor.getRecord().getLong(0);
            }
        }
    }
}
