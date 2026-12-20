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

package io.questdb.test.cutlass.qwp.e2e;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.mv.MatViewBackfillValidator;
import io.questdb.cairo.mv.MatViewRefreshJob;
import io.questdb.cairo.mv.MatViewState;
import io.questdb.cairo.wal.ApplyWal2TableJob;
import io.questdb.cairo.wal.WalTxnType;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.client.LineSenderSchemaException;
import io.questdb.client.LineSenderServerException;
import io.questdb.client.Sender;
import io.questdb.client.SenderError;
import io.questdb.client.SenderErrorHandler;
import io.questdb.client.cutlass.http.client.WebSocketClient;
import io.questdb.client.cutlass.line.LineSenderException;
import io.questdb.client.cutlass.qwp.client.QwpWebSocketEncoder;
import io.questdb.client.cutlass.qwp.client.QwpWebSocketSender;
import io.questdb.client.cutlass.qwp.client.WebSocketResponse;
import io.questdb.client.cutlass.qwp.protocol.QwpTableBuffer;
import io.questdb.client.std.Decimal128;
import io.questdb.client.std.Decimal256;
import io.questdb.client.std.Decimal64;
import io.questdb.client.std.bytes.DirectByteSlice;
import io.questdb.cutlass.qwp.protocol.QwpConstants;
import io.questdb.cutlass.qwp.protocol.QwpFixedWidthColumnCursor;
import io.questdb.cutlass.qwp.protocol.QwpMessageCursor;
import io.questdb.cutlass.qwp.protocol.QwpTableBlockCursor;
import io.questdb.mp.Job;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.MemoryTag;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.CommonUtils;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.lang.reflect.Array;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static io.questdb.client.cutlass.qwp.protocol.QwpConstants.TYPE_GEOHASH;
import static io.questdb.test.cutlass.qwp.e2e.QwpSchemaE2ETestUtils.connectLegacyClient;
import static io.questdb.test.cutlass.qwp.e2e.QwpSchemaE2ETestUtils.receiveResponse;

/**
 * End-to-end tests for the QWP (QuestDB Wire Protocol) WebSocket sender.
 * <p>
 * Tests verify that all QWP native types arrive correctly (exact type match)
 * and that reasonable type coercions work (e.g., client sends INT but server
 * column is LONG).
 * <p>
 * Each test starts a minimal HTTP server with just the QWP WebSocket handler,
 * sends data via {@link QwpWebSocketSender}, and asserts the results with SQL queries.
 */
public class QwpSenderE2ETest extends AbstractQwpWebSocketTest {
    // base max 12:00 and REFRESH LIMIT 1 HOUR put the view's boundary bucket floor at 11:00
    private static final String MANAGED_ZONE_MESSAGE = "backfill row falls in or past the managed zone of materialized view [view=v, "
            + "maxRowTs=2024-09-10T12:45:00.000000Z, rowBucket=[2024-09-10T12:00:00.000000Z, 2024-09-10T13:00:00.000000Z), "
            + "boundaryBucketFloor=2024-09-10T11:00:00.000000Z]; backfill bucket end must be at-or-before the boundary bucket floor";
    // a view without REFRESH LIMIT that gains one once its WAL applies an ALTER: a replay after the apply can pass
    private static final String PENDING_LIMIT_MESSAGE = "cannot modify materialized view until its REFRESH LIMIT applies [view=v]";
    // a view row without a timestamp takes the server's time, past the view's frozen zone at every replay
    private static final String SERVER_TIMESTAMP_MESSAGE = "backfill row without a designated timestamp takes the server's time, "
            + "which falls in or past the managed zone of materialized view [view=v]";
    // the rows of createViewWithoutLimit()'s view
    private static final String UNLIMITED_VIEW_ROWS = """
            sym\tprice\tts
            a\t1.0\t2024-09-10T09:00:00.000000Z
            a\t2.0\t2024-09-10T12:00:00.000000Z
            """;
    // a view without REFRESH LIMIT and none on its way: no replay can pass
    private static final String VIEW_GATE_MESSAGE = "cannot modify materialized view [view=v]";

    public static <T> T createDoubleArray(int... shape) {
        int[] indices = new int[shape.length];
        return buildNestedArray(ArrayDataType.DOUBLE, shape, 0, indices);
    }

    @Test
    public void testAsyncModeAutoFlushOnClose() throws Exception {
        runInContext((port) -> {
            // Don't call flush() - close() should flush automatically
            try (QwpWebSocketSender sender = connectWs(port)) {
                for (int i = 0; i < 25; i++) {
                    sender.table("async_auto_flush")
                            .longColumn("id", i)
                            .at(1_000_000_000_000L + i * 1000L, ChronoUnit.MICROS);
                }
                // No explicit flush() - close() handles it
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM async_auto_flush")
                    .noLeakCheck()
                    .returnsOnce("count\n25\n");
        });
    }

    @Test
    public void testAsyncModeLargeNumberOfRows() throws Exception {
        // 25M-row async ingest is a throughput / correctness-at-scale test,
        // not a fragmentation test. AbstractQwpWebSocketTest's @Before picks
        // random send/recv fragmentation chunks in [1, 500]; on an unlucky
        // seed (e.g. chunk = a handful of bytes), the per-send overhead on
        // the wire path makes the I/O thread the producer's bottleneck and
        // the cursor ring fills well before the inner loop finishes, then
        // appendBlocking throws after 30s. Dedicated fuzz / protocol tests
        // cover fragmentation; pin both chunks high here so the seed cannot
        // turn this test into a wire-throughput stress test in disguise.
        sendChunk = Integer.MAX_VALUE;
        recvChunk = Integer.MAX_VALUE;
        // For the same reason, pin NOSYNC: under the suite's ADAPTIVE mode every
        // WAL commit flushes its column and event files before sequencing. On
        // Windows that is a FlushFileBuffers per file per commit, which slows
        // this ingest 25-35x (~10 s -> 340-400 s) and can stall the server long
        // enough to trip the client's 30 s backpressure and 300 s close drain.
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
        runInContext((port) -> {
            try (QwpWebSocketSender sender = connectWs(port)) {
                for (int i = 0; i < 25_000_000; i++) {
                    sender.table("async_large")
                            .longColumn("id", i)
                            .doubleColumn("value", i * 1.1)
                            .at(1_000_000_000_000L + i * 1000L, ChronoUnit.MICROS);
                }
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM async_large")
                    .noLeakCheck()
                    .returnsOnce("count\n25000000\n");
        });
    }

    @Test
    public void testAsyncModeMultipleRows() throws Exception {
        runInContext((port) -> {
            try (QwpWebSocketSender sender = connectWs(port)) {
                for (int i = 0; i < 200_000; i++) {
                    sender.table("async_multi")
                            .longColumn("id", i)
                            .at(1_000_000_000_000L + i * 1000L, ChronoUnit.MICROS);
                }
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM async_multi")
                    .noLeakCheck()
                    .returnsOnce("count\n200000\n");
        });
    }

    @Test
    public void testAsyncModeSingleRowOnFiberHost() throws Exception {
        workerPoolMode = WorkerPoolMode.FIBER_HOST;
        runInContext((port) -> {
            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table("async_single")
                        .longColumn("value", 42L)
                        .at(1_000_000_000_000L, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM async_single")
                    .noLeakCheck()
                    .returnsOnce("count\n1\n");
            assertQuery("SELECT value FROM async_single")
                    .noLeakCheck()
                    .returnsOnce("value\n42\n");
        });
    }

    /**
     * Stress test for server ACK mechanism.
     * Creates many small batches (autoFlushRows=2) to force frequent buffer recycling.
     * With 200 rows and autoFlushRows=2, this creates 100 batches.
     * Since we only have 2 buffers, this requires ACKs to work correctly for buffer recycling.
     */
    @Test
    public void testAsyncModeStressAcks() throws Exception {
        runInContext((port) -> {
            // Configure to flush every 2 rows - creates many small batches
            try (QwpWebSocketSender sender = connectWs(port,
                    2,
                    1024 * 1024,
                    100_000_000L)) {
                // 200 rows / 2 per batch = 100 batches
                for (int i = 0; i < 200; i++) {
                    sender.table("ack_stress")
                            .longColumn("id", i)
                            .at(1_000_000_000_000L + i * 1000L, ChronoUnit.MICROS);
                }
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM ack_stress")
                    .noLeakCheck()
                    .returnsOnce("count\n200\n");
        });
    }

    @Test
    public void testAsyncModeWithMultipleTables() throws Exception {
        runInContext((port) -> {
            try (QwpWebSocketSender sender = connectWs(port)) {
                for (int i = 0; i < 50; i++) {
                    // Interleave writes to two tables
                    sender.table("async_table_a")
                            .longColumn("id", i)
                            .at(1_000_000_000_000L + i * 1000L, ChronoUnit.MICROS);
                    sender.table("async_table_b")
                            .doubleColumn("value", i * 2.5)
                            .at(1_000_000_000_000L + i * 1000L, ChronoUnit.MICROS);
                }
                sender.flush();
            }

            drainWalQueue();
            drainWalQueue();
            assertQuery("SELECT count() FROM async_table_a")
                    .noLeakCheck()
                    .returnsOnce("count\n50\n");
            assertQuery("SELECT count() FROM async_table_b")
                    .noLeakCheck()
                    .returnsOnce("count\n50\n");
        });
    }

    @Test
    public void testAsyncModeWithRowBasedFlush() throws Exception {
        runInContext((port) -> {
            // Configure to flush every 10 rows
            try (QwpWebSocketSender sender = connectWs(port,
                    10,
                    1024 * 1024,
                    100_000_000L)) {
                for (int i = 0; i < 50; i++) {
                    sender.table("async_row_flush")
                            .longColumn("id", i)
                            .at(1_000_000_000_000L + i * 1000L, ChronoUnit.MICROS);
                }
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM async_row_flush")
                    .noLeakCheck()
                    .returnsOnce("count\n50\n");
        });
    }

    @Test
    public void testAtNowServerAssignedTimestamp() throws Exception {
        runInContext((port) -> {
            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table("test_at_now")
                        .longColumn("value", 100L)
                        .atNow();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM test_at_now")
                    .noLeakCheck()
                    .returnsOnce("count\n1\n");
        });
    }

    @Test
    public void testAutoCreateBinaryColumn() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_auto_binary";
            // Pre-create without the binary column so QwpWalAppender promotes
            // TYPE_BINARY on first ingest to a BINARY column.
            execute("CREATE TABLE " + table + " (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");

            byte[] payload = {0x00, 0x7F, (byte) 0x80, (byte) 0xFF, 0x10, 0x20};

            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(table)
                        .binaryColumn("b", payload)
                        .at(1_000_000, ChronoUnit.MICROS);
                // Row 2 omits the column -- implicit NULL via the null bitmap.
                sender.table(table)
                        .at(2_000_000, ChronoUnit.MICROS);
                // Row 3 ships a zero-length value. Cairo's MemoryCARW.putBin
                // / MemoryPARWImpl.putBin now write the length prefix as 0
                // (rather than NULL_LEN) for len == 0, so an empty byte[]
                // round-trips as an empty (non-null) BINARY -- matching the
                // BinarySequence overload's behavior and the QWP wire spec
                // which distinguishes the null bitmap from the per-row
                // length.
                sender.table(table)
                        .binaryColumn("b", new byte[0])
                        .at(3_000_000, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT \"column\", type FROM table_columns('" + table + "') WHERE \"column\" = 'b'")
                    .noLeakCheck()
                    .returnsOnce("column\ttype\nb\tBINARY\n");
            // length() returns -1 for NULL and the byte count otherwise.
            // Row 2 is NULL (column omitted), row 3 is an empty non-null
            // BINARY -- pinned distinct from null.
            assertQuery("SELECT length(b) AS len FROM " + table + " ORDER BY ts")
                    .noLeakCheck()
                    .returnsOnce("""
                            len
                            6
                            -1
                            0
                            """);
            // Stronger regression than length() alone: pin isNull(b) so a
            // future regression that flips empty back to null (e.g. by
            // restoring the putBin(addr, 0) -> NULL_LEN shortcut) trips
            // here rather than only in length-based assertions.
            assertQuery("SELECT b IS NULL AS isnull FROM " + table + " ORDER BY ts")
                    .noLeakCheck()
                    .returnsOnce("""
                            isnull
                            false
                            true
                            false
                            """);
        });
    }

    @Test
    public void testAutoCreateByteColumn() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_auto_byte";
            // Pre-create the table without the byte column so QwpWalAppender
            // auto-creates it, exercising the TYPE_BYTE branch in mapQwpTypeToQuestDB.
            execute("CREATE TABLE " + table + " (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");

            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(table)
                        .byteColumn("b", (byte) 42)
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT b FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("b\n42\n");
        });
    }

    @Test
    public void testAutoCreateDecimalColumns() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_auto_decimal";
            // Pre-create the table without decimal columns so QwpWalAppender
            // auto-creates them, exercising the private mapQwpTypeToQuestDB
            // overload that extracts decimal scale from the wire data.
            execute("CREATE TABLE " + table + " (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");

            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(table)
                        .decimalColumn("d64", Decimal64.fromLong(12_345, 2))
                        .decimalColumn("d128", Decimal128.fromLong(67_890, 3))
                        .decimalColumn("d256", Decimal256.fromLong(11_111, 1))
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("count\n1\n");
            assertQuery("SELECT d64, d128, d256 FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("""
                            d64\td128\td256
                            123.45\t67.890\t1111.1
                            """);
        });
    }

    @Test
    public void testAutoCreateGeoHashColumns() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_auto_geohash";
            // Pre-create the table without geohash columns so QwpWalAppender
            // auto-creates them at each declared precision -- the wire-side
            // precision drives the chosen storage class:
            //   5b  -> GEOBYTE  (GEOHASH(1c))
            //   15b -> GEOSHORT (GEOHASH(3c))
            //   20b -> GEOINT   (GEOHASH(4c))
            //   35b -> GEOLONG  (GEOHASH(7c))
            execute("CREATE TABLE " + table + " (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");

            try (QwpWebSocketSender sender = connectWs(port)) {
                // Row 1: long+precision overload, hitting all four storage classes.
                // High bits set in the long are masked by the sender; the row
                // should round-trip the low precisionBits intact.
                sender.table(table)
                        .geoHashColumn("g5", 0x1FL, 5)
                        .geoHashColumn("g15", 0x7FFFL, 15)
                        .geoHashColumn("g20", 0xF_FFFFL, 20)
                        .geoHashColumn("g35", 0x7_FFFF_FFFFL, 35)
                        .at(1_000_000, ChronoUnit.MICROS);
                // Row 2: base32 string overload; lengths derive precision as len*5.
                // "s24se0g" lands inside GEOHASH(35b)/GEOLONG storage.
                sender.table(table)
                        .geoHashColumn("g5", "u")
                        .geoHashColumn("g15", "u33")
                        .geoHashColumn("g20", "u33d")
                        .geoHashColumn("g35", "s24se0g")
                        .at(2_000_000, ChronoUnit.MICROS);
                // Row 3: skip all geohash columns -> writes implicit NULLs via the
                // null bitmap, exercising the sparse path.
                sender.table(table)
                        .at(3_000_000, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            // Verify auto-created column types match the declared precisions.
            assertQuery("SELECT \"column\", type FROM table_columns('" + table + "') WHERE \"column\" LIKE 'g%' ORDER BY \"column\"")
                    .noLeakCheck()
                    .returnsOnce("""
                            column\ttype
                            g15\tGEOHASH(3c)
                            g20\tGEOHASH(4c)
                            g35\tGEOHASH(7c)
                            g5\tGEOHASH(1c)
                            """);
            // Round-trip values. Row 1 was bit-packed: 0x1F renders as 'z' (the
            // last base32 digit), 0x7FFF / 0xFFFFF / 0x7FFFFFFFF are the all-ones
            // payload for each precision and render to the top base32 chars.
            assertQuery("SELECT g5, g15, g20, g35 FROM " + table + " ORDER BY ts")
                    .noLeakCheck()
                    .returnsOnce("""
                            g5\tg15\tg20\tg35
                            z\tzzz\tzzzz\tzzzzzzz
                            u\tu33\tu33d\ts24se0g
                            \t\t\t
                            """);
        });
    }

    @Test
    public void testAutoCreateIPv4Column() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_auto_ipv4";
            // Pre-create the table without the IPv4 column so QwpWalAppender
            // auto-creates it, exercising the TYPE_IPV4 branch in
            // mapQwpTypeToQuestDB plus the IPv4 null-aware arm in
            // WalColumnarRowAppender.putFixedColumn (a null row forces the
            // sparse path; 0.0.0.0 is QuestDB's IPv4 NULL sentinel).
            execute("CREATE TABLE " + table + " (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");

            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(table)
                        .ipv4Column("addr", 0xC0A80101) // 192.168.1.1
                        .at(1_000_000, ChronoUnit.MICROS);
                // Same column omitted on row 2 -> auto-NULL via the writer's null-aware path.
                sender.table(table)
                        .at(2_000_000, ChronoUnit.MICROS);
                // String-overload parses the dotted-quad client-side.
                sender.table(table)
                        .ipv4Column("addr", "10.0.0.1")
                        .at(3_000_000, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            // Verify the column was auto-created with the right QuestDB type.
            assertQuery("SELECT type FROM table_columns('" + table + "') WHERE column = 'addr'")
                    .noLeakCheck()
                    .returnsOnce("type\nIPv4\n");
            assertQuery("SELECT coalesce(addr::string, 'null') v FROM " + table + " ORDER BY ts")
                    .noLeakCheck()
                    .returnsOnce("""
                            v
                            192.168.1.1
                            null
                            10.0.0.1
                            """);
        });
    }

    @Test
    public void testAutoCreateNewColumnsDisabled() throws Exception {
        runInContextNoAutoCreate((port) -> {
            String table = "test_qwp_no_auto_col";
            execute("CREATE TABLE " + table + " (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");

            assertServerRejection(port, table,
                    (s, t) -> s.table(t).longColumn("v", 1L).longColumn("extra", 2L).at(1_000_000, ChronoUnit.MICROS),
                    "new columns not allowed", "column=extra");
        });
    }

    @Test
    public void testAutoCreateVarcharColumn() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_auto_varchar";

            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(table)
                        .stringColumn("msg", "hello")
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT msg FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("msg\nhello\n");
            // stringColumn() must send the VARCHAR wire type (0x0F), so the
            // auto-created column type must be VARCHAR, not STRING.
            assertQuery("SELECT \"column\", type FROM table_columns('" + table + "') WHERE \"column\" = 'msg'")
                    .noLeakCheck()
                    .returnsOnce("column\ttype\nmsg\tVARCHAR\n");
        });
    }

    @Test
    public void testBinaryColumnFromNativePointer() throws Exception {
        // Exercises the zero-allocation overloads binaryColumn(name, ptr, len)
        // and binaryColumn(name, DirectByteSlice). Both must land the same
        // bytes as the byte[] form.
        runInContext((port) -> {
            String table = "test_qwp_binary_ptr";
            execute("CREATE TABLE " + table + " (b BINARY, ts TIMESTAMP) "
                    + "TIMESTAMP(ts) PARTITION BY DAY WAL");

            byte[] payload = {(byte) 0xDE, (byte) 0xAD, (byte) 0xBE, (byte) 0xEF};
            long ptr = Unsafe.malloc(payload.length, MemoryTag.NATIVE_DEFAULT);
            try {
                for (int i = 0; i < payload.length; i++) {
                    Unsafe.putByte(ptr + i, payload[i]);
                }

                try (QwpWebSocketSender sender = connectWs(port)) {
                    sender.table(table)
                            .binaryColumn("b", ptr, payload.length)
                            .at(1_000_000, ChronoUnit.MICROS);
                    DirectByteSlice slice = new DirectByteSlice().of(ptr, payload.length);
                    sender.table(table)
                            .binaryColumn("b", slice)
                            .at(2_000_000, ChronoUnit.MICROS);
                    sender.flush();
                }
            } finally {
                Unsafe.free(ptr, payload.length, MemoryTag.NATIVE_DEFAULT);
            }

            drainWalQueue();
            assertQuery("SELECT length(b) AS len FROM " + table + " ORDER BY ts")
                    .noLeakCheck()
                    .returnsOnce("""
                            len
                            4
                            4
                            """);
        });
    }

    @Test
    public void testBinaryColumnValidation() throws Exception {
        runInContext((port) -> {
            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table("dummy");
                assertSchemaError(LineSenderSchemaException.Reason.INVALID_VALUE,
                        () -> sender.binaryColumn("b", (byte[]) null),
                        "table=dummy", "column=b", "inputType=BINARY", "targetType=BINARY");
                assertSchemaError(LineSenderSchemaException.Reason.INVALID_VALUE,
                        () -> sender.binaryColumn("b", (DirectByteSlice) null),
                        "table=dummy", "column=b", "inputType=BINARY", "targetType=BINARY");
                Assert.assertEquals(-1, sender.flushAndGetSequence());
            }
            assertQuery("select count() from tables() where table_name = 'dummy'")
                    .noLeakCheck()
                    .expectSize().noRandomAccess().returns("count\n0\n");
        });
    }

    @Test
    public void testBinaryColumnVarcharSourceCoercesToBinary() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_binary_from_varchar";
            // Pre-create the table with a BINARY column. The client only has a
            // stringColumn(...) helper, which sends TYPE_VARCHAR; QwpWalAppender's
            // BINARY arm accepts both TYPE_BINARY and TYPE_VARCHAR sources because
            // their wire layouts are identical, so the raw UTF-8 bytes land as
            // BINARY without any reinterpretation step.
            execute("CREATE TABLE " + table + " (b BINARY, ts TIMESTAMP) "
                    + "TIMESTAMP(ts) PARTITION BY DAY WAL");

            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(table)
                        .stringColumn("b", "hello") // 5 UTF-8 bytes
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT length(b) AS len FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("len\n5\n");
        });
    }

    @Test
    public void testBinarySourceRejectedByCharTarget() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_char_rejects_binary";
            // Symmetric pin to testBinarySourceRejectedByVarcharTarget: a
            // TYPE_BINARY wire payload must not be silently reinterpreted
            // as text when the target column is CHAR. Without the guard
            // QwpStringColumnCursor would route through putCharColumn and
            // pick a CHAR from the leading byte(s).
            execute("CREATE TABLE " + table + " (v CHAR, marker LONG, ts TIMESTAMP) "
                    + "TIMESTAMP(ts) PARTITION BY DAY WAL");

            byte[] payload = {(byte) 0x80, (byte) 0xFF, 0x00, 0x7F};

            assertLegacyBinaryRejectedAndPublicSenderRecovers(port, table, "CHAR", payload);
        });
    }

    @Test
    public void testBinarySourceRejectedByStringTarget() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_string_rejects_binary";
            // Symmetric pin to testBinarySourceRejectedByVarcharTarget: raw
            // binary bytes must not land in a STRING column where
            // Utf8s.directUtf8ToUtf16 would reinterpret them as text.
            execute("CREATE TABLE " + table + " (v STRING, marker LONG, ts TIMESTAMP) "
                    + "TIMESTAMP(ts) PARTITION BY DAY WAL");

            byte[] payload = {(byte) 0x80, (byte) 0xFF, 0x00, 0x7F};

            assertLegacyBinaryRejectedAndPublicSenderRecovers(port, table, "STRING", payload);
        });
    }

    @Test
    public void testBinarySourceRejectedBySymbolTarget() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_symbol_rejects_binary";
            // Symmetric pin to testBinarySourceRejectedByVarcharTarget: raw
            // binary bytes must not be interned as a symbol via
            // putStringToSymbolColumn.
            execute("CREATE TABLE " + table + " (v SYMBOL, marker LONG, ts TIMESTAMP) "
                    + "TIMESTAMP(ts) PARTITION BY DAY WAL");

            byte[] payload = {(byte) 0x80, (byte) 0xFF, 0x00, 0x7F};

            assertLegacyBinaryRejectedAndPublicSenderRecovers(port, table, "SYMBOL", payload);
        });
    }

    @Test
    public void testBinarySourceRejectedByVarcharTarget() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_varchar_rejects_binary";
            // Keep both independent observations: the server rejects a raw,
            // unflagged TYPE_BINARY source and schema-aware Sender rejects it
            // locally before publishing a row.
            execute("CREATE TABLE " + table + " (v VARCHAR, marker LONG, ts TIMESTAMP) "
                    + "TIMESTAMP(ts) PARTITION BY DAY WAL");

            // Non-UTF-8 bytes: 0x80 is a continuation byte without a lead,
            // 0xFF is never valid UTF-8. If these land in a VARCHAR column
            // they break the UTF-8 invariant the rest of QuestDB assumes.
            byte[] payload = {(byte) 0x80, (byte) 0xFF, 0x00, 0x7F};

            assertLegacyBinaryRejectedAndPublicSenderRecovers(port, table, "VARCHAR", payload);
        });
    }

    @Test
    public void testBoolean() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_boolean";

            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(table)
                        .boolColumn("b", true)
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.table(table)
                        .boolColumn("b", false)
                        .at(2_000_000, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("count\n2\n");
            assertQuery("SELECT b, timestamp FROM " + table + " ORDER BY timestamp")
                    .noLeakCheck()
                    .returnsOnce("""
                            b\ttimestamp
                            true\t1970-01-01T00:00:01.000000Z
                            false\t1970-01-01T00:00:02.000000Z
                            """);
        });
    }

    @Test
    public void testByte() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_byte";
            execute("CREATE TABLE " + table + " (" +
                    "b BYTE, " +
                    "ts TIMESTAMP" +
                    ") TIMESTAMP(ts) PARTITION BY DAY WAL");

            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(table)
                        .byteColumn("b", (byte) -1)
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.table(table)
                        .byteColumn("b", (byte) 0)
                        .at(2_000_000, ChronoUnit.MICROS);
                sender.table(table)
                        .byteColumn("b", (byte) 127)
                        .at(3_000_000, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("count\n3\n");
        });
    }

    @Test
    public void testChar() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_char";

            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(table)
                        .charColumn("c", 'A')
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.table(table)
                        .charColumn("c", 'Z')
                        .at(2_000_000, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("count\n2\n");
            assertQuery("SELECT c, timestamp FROM " + table + " ORDER BY timestamp")
                    .noLeakCheck()
                    .returnsOnce("""
                            c\ttimestamp
                            A\t1970-01-01T00:00:01.000000Z
                            Z\t1970-01-01T00:00:02.000000Z
                            """);
        });
    }

    @Test
    public void testCloseDropsUnfinishedRowAndSendsCompleteRows() throws Exception {
        runInContext(port -> {
            for (Sender.SchemaMode mode : new Sender.SchemaMode[]{Sender.SchemaMode.AUTO, Sender.SchemaMode.OFF}) {
                final String table = "close_unfinished_" + mode.name().toLowerCase(Locale.ROOT);
                execute("CREATE TABLE " + table + " (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final AtomicReference<SenderError> error = new AtomicReference<>();
                try (QwpWebSocketSender sender = connectWs(port, error::set, 1, mode)) {
                    for (int i = 0; i < 3; i++) {
                        sender.table(table).longColumn("v", i).at(1_000_000L + i, ChronoUnit.MICROS);
                    }
                    // The caller starts a row and never finishes it. The row sets a
                    // column the table lacks, which must not reach the table either.
                    sender.table(table).longColumn("v", 99).longColumn("extra", 100);
                }
                Assert.assertNull(mode.name(), error.get());
                drainWalQueue();
                assertQuery("SELECT * FROM " + table).noLeakCheck().timestamp("ts").expectSize().returns("""
                        v\tts
                        0\t1970-01-01T00:00:01.000000Z
                        1\t1970-01-01T00:00:01.000001Z
                        2\t1970-01-01T00:00:01.000002Z
                        """);
            }
        });
    }

    @Test
    public void testCloseDropsUnfinishedRowOfAnotherTable() throws Exception {
        runInContext(port -> {
            for (Sender.SchemaMode mode : new Sender.SchemaMode[]{Sender.SchemaMode.AUTO, Sender.SchemaMode.OFF}) {
                final String suffix = mode.name().toLowerCase(Locale.ROOT);
                final String table = "close_complete_" + suffix;
                execute("CREATE TABLE " + table + " (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final AtomicReference<SenderError> error = new AtomicReference<>();
                try (QwpWebSocketSender sender = connectWs(port, error::set, 1, mode)) {
                    sender.table(table).longColumn("v", 1).at(1_000_000L, ChronoUnit.MICROS);
                    // The unfinished row belongs to a table that does not exist.
                    sender.table("close_never_" + suffix).longColumn("v", 99);
                }
                // A sender that holds nothing but an unfinished row sends nothing.
                try (QwpWebSocketSender sender = connectWs(port, error::set, 1, mode)) {
                    sender.table("close_alone_" + suffix).longColumn("v", 99);
                }
                Assert.assertNull(mode.name(), error.get());
                drainWalQueue();
                assertQuery("SELECT * FROM " + table).noLeakCheck().timestamp("ts").expectSize().returns("""
                        v\tts
                        1\t1970-01-01T00:00:01.000000Z
                        """);
                Assert.assertNull(engine.getTableTokenIfExists("close_never_" + suffix));
                Assert.assertNull(engine.getTableTokenIfExists("close_alone_" + suffix));
            }
        });
    }

    /**
     * Regression coverage for the silent-loss-on-close path: when the user
     * calls only close() (no flush() afterwards) and the I/O loop has latched
     * a terminal SenderError, close() must propagate it rather than swallow
     * and log. Without this guarantee, server-side rejections (here:
     * MESSAGE_TOO_BIG triggered by a frame larger than recvBufferSize)
     * disappear silently.
     */
    @Test
    public void testCloseRethrowsLatchedTerminalError() throws Exception {
        // Tight server recv buffer + a client configured to bypass the byte
        // auto-flush (so it cannot self-clamp to the server-advertised cap)
        // forces the 1000-row default batch to overflow on flush. When the
        // server advertises X-QWP-Max-Batch-Size at handshake the default
        // sender clamps to it -- this test explicitly disables that path by
        // setting auto_flush_bytes=off so the rejection branch still fires.
        // The interval trigger stays on, an hour long so it never fires: a
        // sender with no auto-flush trigger is a strict transaction, which
        // close() discards instead of flushing.
        runInContext((port) -> {
            try (QwpWebSocketSender sender = connectWs(port, /*rows*/ 0, /*bytes*/ 0, TimeUnit.HOURS.toNanos(1))) {
                for (int i = 0; i < 1500; i++) {
                    sender.table("close_rethrow")
                            .stringColumn("payload", "x".repeat(64))
                            .at(1_000_000_000_000L + i, ChronoUnit.MICROS);
                }
                // No explicit flush(); rely on close() to flush + drain. The
                // server will reject the oversized frame with a MESSAGE_TOO_BIG
                // close, which the I/O loop latches as a HALT-policy SenderError.
            } catch (LineSenderException expected) {
                // Either the typed LineSenderServerException (HALT latched
                // before drainOnClose returns) or a generic LineSenderException
                // wrapping the close failure. Either is acceptable; the point
                // is that close() did NOT silently swallow the rejection.
                return;
            }
            Assert.fail("Expected close() to propagate the latched terminal error");
        }, 2048);
    }

    @Test
    public void testCoercionToBoolean() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_coerce_to_boolean";
            execute("CREATE TABLE " + table + " (" +
                    "from_string BOOLEAN, ts TIMESTAMP" +
                    ") TIMESTAMP(ts) PARTITION BY DAY WAL");

            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(table)
                        .stringColumn("from_string", "true")
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("count\n1\n");
            assertQuery("SELECT from_string FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("""
                            from_string
                            true
                            """);
        });
    }

    @Test
    public void testCoercionToBooleanErrors() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_coerce_boolean_err";
            execute("CREATE TABLE " + table + " (v BOOLEAN, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");

            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).byteColumn("v", (byte) 1).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).charColumn("v", 'A').at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).decimalColumn("v", Decimal64.fromLong(100, 2)).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).doubleColumn("v", 3.14).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).floatColumn("v", 1.5f).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).intColumn("v", 1).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).longColumn("v", 1L).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).long256Column("v", 1, 0, 0, 0).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).shortColumn("v", (short) 1).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).symbol("v", "hello").at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).timestampColumn("v", 1_645_747_200_000_000L, ChronoUnit.MICROS).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> {
                        UUID uuid = UUID.fromString("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11");
                        s.table(t).uuidColumn("v", uuid.getLeastSignificantBits(), uuid.getMostSignificantBits()).at(1_000_000, ChronoUnit.MICROS);
                    });
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).stringColumn("v", "yes").at(1_000_000, ChronoUnit.MICROS));
        });
    }

    @Test
    public void testCoercionToByte() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_coerce_to_byte";
            execute("CREATE TABLE " + table + " (" +
                    "from_double BYTE, from_float BYTE, from_int BYTE, from_long BYTE, from_short BYTE, from_string BYTE, ts TIMESTAMP" +
                    ") TIMESTAMP(ts) PARTITION BY DAY WAL");

            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(table)
                        .doubleColumn("from_double", 42.0)
                        .floatColumn("from_float", 7.0f)
                        .intColumn("from_int", 42)
                        .longColumn("from_long", 42)
                        .shortColumn("from_short", (short) 42)
                        .stringColumn("from_string", "42")
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("count\n1\n");
            assertQuery("SELECT from_double, from_float, from_int, from_long, from_short, from_string FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("""
                            from_double\tfrom_float\tfrom_int\tfrom_long\tfrom_short\tfrom_string
                            42\t7\t42\t42\t42\t42
                            """);
        });
    }

    @Test
    public void testCoercionToByteErrors() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_coerce_byte_err";
            execute("CREATE TABLE " + table + " (v BYTE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");

            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).charColumn("v", 'A').at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).doubleColumn("v", 200.0).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).doubleColumn("v", 42.5).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).intColumn("v", 128).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).longColumn("v", 128L).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).long256Column("v", 1, 0, 0, 0).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).shortColumn("v", (short) 200).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).symbol("v", "hello").at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).timestampColumn("v", 1_645_747_200_000_000L, ChronoUnit.MICROS).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> {
                        UUID uuid = UUID.fromString("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11");
                        s.table(t).uuidColumn("v", uuid.getLeastSignificantBits(), uuid.getMostSignificantBits()).at(1_000_000, ChronoUnit.MICROS);
                    });
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).stringColumn("v", "abc").at(1_000_000, ChronoUnit.MICROS));
        });
    }

    @Test
    public void testCoercionToChar() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_coerce_to_char";
            execute("CREATE TABLE " + table + " (" +
                    "from_string CHAR, ts TIMESTAMP" +
                    ") TIMESTAMP(ts) PARTITION BY DAY WAL");

            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(table)
                        .stringColumn("from_string", "A")
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("count\n1\n");
            assertQuery("SELECT from_string FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("""
                            from_string
                            A
                            """);
        });
    }

    @Test
    public void testCoercionToCharErrors() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_coerce_char_err";
            execute("CREATE TABLE " + table + " (v CHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");

            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).boolColumn("v", true).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).byteColumn("v", (byte) 65).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).doubleColumn("v", 3.14).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).floatColumn("v", 1.5f).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).intColumn("v", 65).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).longColumn("v", 65L).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).long256Column("v", 1, 0, 0, 0).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).shortColumn("v", (short) 65).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).symbol("v", "hello").at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).timestampColumn("v", 1_645_747_200_000_000L, ChronoUnit.MICROS).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> {
                        UUID uuid = UUID.fromString("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11");
                        s.table(t).uuidColumn("v", uuid.getLeastSignificantBits(), uuid.getMostSignificantBits()).at(1_000_000, ChronoUnit.MICROS);
                    });
        });
    }

    @Test
    public void testCoercionToDate() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_coerce_to_date";
            execute("CREATE TABLE " + table + " (" +
                    "from_byte DATE, from_int DATE, from_long DATE, from_short DATE, from_string DATE, ts TIMESTAMP" +
                    ") TIMESTAMP(ts) PARTITION BY DAY WAL");

            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(table)
                        .byteColumn("from_byte", (byte) 0)
                        .intColumn("from_int", 86_400_000)
                        .longColumn("from_long", 86_400_000L)
                        .shortColumn("from_short", (short) 0)
                        .stringColumn("from_string", "2022-02-25T00:00:00.000Z")
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("count\n1\n");
            assertQuery("SELECT from_byte, from_int, from_long, from_short, from_string FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("""
                            from_byte\tfrom_int\tfrom_long\tfrom_short\tfrom_string
                            1970-01-01T00:00:00.000Z\t1970-01-02T00:00:00.000Z\t1970-01-02T00:00:00.000Z\t1970-01-01T00:00:00.000Z\t2022-02-25T00:00:00.000Z
                            """);
        });
    }

    @Test
    public void testCoercionToDateErrors() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_coerce_date_err";
            execute("CREATE TABLE " + table + " (v DATE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");

            try (QwpWebSocketSender sender = connectWs(port)) {
                assertSchemaError(LineSenderSchemaException.Reason.INVALID_VALUE,
                        () -> sender.table(table).boolColumn("v", true),
                        "inputType=BOOLEAN", "targetType=DATE");
                assertSchemaError(LineSenderSchemaException.Reason.INVALID_VALUE,
                        () -> sender.table(table).charColumn("v", 'A'),
                        "inputType=CHAR", "targetType=DATE");
                assertSchemaError(LineSenderSchemaException.Reason.INVALID_VALUE,
                        () -> sender.table(table).decimalColumn("v", Decimal64.fromLong(100, 2)),
                        "inputType=DECIMAL64", "targetType=DATE");
                assertSchemaError(LineSenderSchemaException.Reason.INVALID_VALUE,
                        () -> sender.table(table).doubleColumn("v", 3.14),
                        "inputType=DOUBLE", "targetType=DATE");
                assertSchemaError(LineSenderSchemaException.Reason.INVALID_VALUE,
                        () -> sender.table(table).floatColumn("v", 1.5f),
                        "inputType=FLOAT", "targetType=DATE");
                assertSchemaError(LineSenderSchemaException.Reason.INVALID_VALUE,
                        () -> sender.table(table).long256Column("v", 1, 0, 0, 0),
                        "inputType=LONG256", "targetType=DATE");
                assertSchemaError(LineSenderSchemaException.Reason.INVALID_VALUE,
                        () -> sender.table(table).symbol("v", "hello"),
                        "inputType=SYMBOL", "targetType=DATE");
                assertSchemaError(LineSenderSchemaException.Reason.INVALID_VALUE,
                        () -> sender.table(table).timestampColumn("v", 1_645_747_200_000_000L, ChronoUnit.MICROS),
                        "inputType=TIMESTAMP", "targetType=DATE");
                UUID uuid = UUID.fromString("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11");
                assertSchemaError(LineSenderSchemaException.Reason.INVALID_VALUE,
                        () -> sender.table(table).uuidColumn(
                                "v", uuid.getLeastSignificantBits(), uuid.getMostSignificantBits()),
                        "inputType=UUID", "targetType=DATE");
                assertSchemaError(LineSenderSchemaException.Reason.INVALID_VALUE,
                        () -> sender.table(table).stringColumn("v", "not_a_date"),
                        "inputType=STRING", "targetType=DATE", "invalid DATE text");

                sender.table(table).stringColumn("v", "1970-01-02").at(1_000_000, ChronoUnit.MICROS);
                sender.flush();
            }
            drainWalQueue();
            assertQuery("select v from " + table).noLeakCheck().expectSize().returns("v\n1970-01-02T00:00:00.000Z\n");
        });
    }

    @Test
    public void testCoercionToDecimal() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_coerce_to_decimal";
            execute("CREATE TABLE " + table + " (" +
                    "from_byte DECIMAL(10,2), from_double DECIMAL(10,2), from_float DECIMAL(10,2), " +
                    "from_int DECIMAL(10,2), from_long DECIMAL(10,2), from_string DECIMAL(10,2), ts TIMESTAMP" +
                    ") TIMESTAMP(ts) PARTITION BY DAY WAL");

            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(table)
                        .byteColumn("from_byte", (byte) 42)
                        .doubleColumn("from_double", 123.45)
                        .floatColumn("from_float", 1.5f)
                        .intColumn("from_int", 42)
                        .longColumn("from_long", 42)
                        .stringColumn("from_string", "123.45")
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("count\n1\n");
            assertQuery("SELECT from_byte, from_double, from_float, from_int, from_long, from_string FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("""
                            from_byte\tfrom_double\tfrom_float\tfrom_int\tfrom_long\tfrom_string
                            42.00\t123.45\t1.50\t42.00\t42.00\t123.45
                            """);
        });
    }

    @Test
    public void testCoercionToDecimal128Errors() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_dec128_err";
            execute("CREATE TABLE " + table + " (v DECIMAL(38,2), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");

            UUID uuid = UUID.fromString("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11");
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).uuidColumn("v", uuid.getLeastSignificantBits(), uuid.getMostSignificantBits()).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).boolColumn("v", true).at(1_000_000, ChronoUnit.MICROS));
        });
    }

    @Test
    public void testCoercionToDecimal256Errors() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_dec256_err";
            execute("CREATE TABLE " + table + " (v DECIMAL(76,2), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");

            UUID uuid = UUID.fromString("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11");
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).uuidColumn("v", uuid.getLeastSignificantBits(), uuid.getMostSignificantBits()).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).boolColumn("v", true).at(1_000_000, ChronoUnit.MICROS));
        });
    }

    @Test
    public void testCoercionToDecimal64Errors() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_dec64_err";
            execute("CREATE TABLE " + table + " (v DECIMAL(18,2), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");

            UUID uuid = UUID.fromString("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11");
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).uuidColumn("v", uuid.getLeastSignificantBits(), uuid.getMostSignificantBits()).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).boolColumn("v", true).at(1_000_000, ChronoUnit.MICROS));
        });
    }

    @Test
    public void testCoercionToDecimalErrors() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_coerce_decimal_err";
            execute("CREATE TABLE " + table + " (v DECIMAL(2,1), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");

            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).boolColumn("v", true).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).doubleColumn("v", 123.456).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).floatColumn("v", 1.25f).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).long256Column("v", 1, 1, 1, 1).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).symbol("v", "hello").at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).timestampColumn("v", 1_645_747_200_000_000L, ChronoUnit.MICROS).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> {
                        UUID uuid = UUID.fromString("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11");
                        s.table(t).uuidColumn("v", uuid.getLeastSignificantBits(), uuid.getMostSignificantBits()).at(1_000_000, ChronoUnit.MICROS);
                    });
            // A value whose precision exceeds the column's is a deterministic overflow.
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).decimalColumn("v", Decimal64.fromLong(1000, 1)).at(1_000_000, ChronoUnit.MICROS));
            // A value with more scale than the column cannot rescale without loss.
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).decimalColumn("v", Decimal64.fromLong(15, 2)).at(1_000_000, ChronoUnit.MICROS));
        });
    }

    @Test
    public void testCoercionToDecimalVariants() throws Exception {
        runInContext((port) -> {
            // dec8: DECIMAL(2,1)
            String dec8 = "test_qwp_dec8_coerce";
            execute("CREATE TABLE " + dec8 + " (from_int DECIMAL(2,1), from_long DECIMAL(2,1), from_byte DECIMAL(2,1), from_short DECIMAL(2,1), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(dec8)
                        .intColumn("from_int", 5)
                        .longColumn("from_long", 5)
                        .byteColumn("from_byte", (byte) 5)
                        .shortColumn("from_short", (short) 5)
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.flush();
            }
            drainWalQueue();
            assertQuery("SELECT from_int, from_long, from_byte, from_short FROM " + dec8)
                    .noLeakCheck()
                    .returnsOnce("from_int\tfrom_long\tfrom_byte\tfrom_short\n5.0\t5.0\t5.0\t5.0\n");

            // dec16: DECIMAL(4,1)
            String dec16 = "test_qwp_dec16_coerce";
            execute("CREATE TABLE " + dec16 + " (from_int DECIMAL(4,1), from_long DECIMAL(4,1), from_byte DECIMAL(4,1), from_short DECIMAL(4,1), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(dec16)
                        .intColumn("from_int", 42)
                        .longColumn("from_long", 42)
                        .byteColumn("from_byte", (byte) 42)
                        .shortColumn("from_short", (short) 42)
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.flush();
            }
            drainWalQueue();
            assertQuery("SELECT from_int, from_long, from_byte, from_short FROM " + dec16)
                    .noLeakCheck()
                    .returnsOnce("from_int\tfrom_long\tfrom_byte\tfrom_short\n42.0\t42.0\t42.0\t42.0\n");

            // dec32: DECIMAL(6,2)
            String dec32 = "test_qwp_dec32_coerce";
            execute("CREATE TABLE " + dec32 + " (from_int DECIMAL(6,2), from_long DECIMAL(6,2), from_byte DECIMAL(6,2), from_short DECIMAL(6,2), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(dec32)
                        .intColumn("from_int", 42)
                        .longColumn("from_long", 42)
                        .byteColumn("from_byte", (byte) 42)
                        .shortColumn("from_short", (short) 42)
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.flush();
            }
            drainWalQueue();
            assertQuery("SELECT from_int, from_long, from_byte, from_short FROM " + dec32)
                    .noLeakCheck()
                    .returnsOnce("from_int\tfrom_long\tfrom_byte\tfrom_short\n42.00\t42.00\t42.00\t42.00\n");

            // dec64: DECIMAL(18,2)
            String dec64 = "test_qwp_dec64_coerce";
            execute("CREATE TABLE " + dec64 + " (from_int DECIMAL(18,2), from_long DECIMAL(18,2), from_byte DECIMAL(18,2), from_short DECIMAL(18,2), from_string DECIMAL(18,2), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(dec64)
                        .intColumn("from_int", Integer.MAX_VALUE)
                        .longColumn("from_long", 42)
                        .byteColumn("from_byte", (byte) 42)
                        .shortColumn("from_short", (short) 42)
                        .stringColumn("from_string", "123.45")
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.flush();
            }
            drainWalQueue();
            assertQuery("SELECT from_int, from_long, from_byte, from_short, from_string FROM " + dec64)
                    .noLeakCheck()
                    .returnsOnce("from_int\tfrom_long\tfrom_byte\tfrom_short\tfrom_string\n2147483647.00\t42.00\t42.00\t42.00\t123.45\n");

            // dec128: DECIMAL(38,2)
            String dec128 = "test_qwp_dec128_coerce";
            execute("CREATE TABLE " + dec128 + " (from_int DECIMAL(38,2), from_long DECIMAL(38,2), from_byte DECIMAL(38,2), from_short DECIMAL(38,2), from_string DECIMAL(38,2), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(dec128)
                        .intColumn("from_int", 42)
                        .longColumn("from_long", 1_000_000_000L)
                        .byteColumn("from_byte", (byte) 42)
                        .shortColumn("from_short", (short) 42)
                        .stringColumn("from_string", "123.45")
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.flush();
            }
            drainWalQueue();
            assertQuery("SELECT from_int, from_long, from_byte, from_short, from_string FROM " + dec128)
                    .noLeakCheck()
                    .returnsOnce("from_int\tfrom_long\tfrom_byte\tfrom_short\tfrom_string\n42.00\t1000000000.00\t42.00\t42.00\t123.45\n");

            // dec256: DECIMAL(76,2)
            String dec256 = "test_qwp_dec256_coerce";
            execute("CREATE TABLE " + dec256 + " (from_int DECIMAL(76,2), from_long DECIMAL(76,2), from_byte DECIMAL(76,2), from_short DECIMAL(76,2), from_string DECIMAL(76,2), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(dec256)
                        .intColumn("from_int", 42)
                        .longColumn("from_long", Long.MAX_VALUE)
                        .byteColumn("from_byte", (byte) 42)
                        .shortColumn("from_short", (short) 42)
                        .stringColumn("from_string", "123.45")
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.flush();
            }
            drainWalQueue();
            assertQuery("SELECT from_int, from_long, from_byte, from_short, from_string FROM " + dec256)
                    .noLeakCheck()
                    .returnsOnce("from_int\tfrom_long\tfrom_byte\tfrom_short\tfrom_string\n42.00\t9223372036854775807.00\t42.00\t42.00\t123.45\n");

            // cross-decimal: dec64 from dec128/dec256
            String xDec64 = "test_qwp_x_dec64_coerce";
            execute("CREATE TABLE " + xDec64 + " (from_dec128 DECIMAL(18,2), from_dec256 DECIMAL(18,2), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(xDec64)
                        .decimalColumn("from_dec128", Decimal128.fromLong(12_345, 2))
                        .decimalColumn("from_dec256", Decimal256.fromLong(12_345, 2))
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.flush();
            }
            drainWalQueue();
            assertQuery("SELECT from_dec128, from_dec256 FROM " + xDec64)
                    .noLeakCheck()
                    .returnsOnce("from_dec128\tfrom_dec256\n123.45\t123.45\n");

            // cross-decimal: dec128 from dec64/dec256
            String xDec128 = "test_qwp_x_dec128_coerce";
            execute("CREATE TABLE " + xDec128 + " (from_dec64 DECIMAL(38,2), from_dec256 DECIMAL(38,2), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(xDec128)
                        .decimalColumn("from_dec64", Decimal64.fromLong(12_345, 2))
                        .decimalColumn("from_dec256", Decimal256.fromLong(12_345, 2))
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.flush();
            }
            drainWalQueue();
            assertQuery("SELECT from_dec64, from_dec256 FROM " + xDec128)
                    .noLeakCheck()
                    .returnsOnce("from_dec64\tfrom_dec256\n123.45\t123.45\n");

            // cross-decimal: dec256 from dec64/dec128
            String xDec256 = "test_qwp_x_dec256_coerce";
            execute("CREATE TABLE " + xDec256 + " (from_dec64 DECIMAL(76,2), from_dec128 DECIMAL(76,2), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(xDec256)
                        .decimalColumn("from_dec64", Decimal64.fromLong(12_345, 2))
                        .decimalColumn("from_dec128", Decimal128.fromLong(12_345, 2))
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.flush();
            }
            drainWalQueue();
            assertQuery("SELECT from_dec64, from_dec128 FROM " + xDec256)
                    .noLeakCheck()
                    .returnsOnce("from_dec64\tfrom_dec128\n123.45\t123.45\n");
        });
    }

    @Test
    public void testCoercionToDouble() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_coerce_to_double";
            execute("CREATE TABLE " + table + " (" +
                    "from_byte DOUBLE, from_float DOUBLE, from_int DOUBLE, from_long DOUBLE, from_short DOUBLE, from_string DOUBLE, ts TIMESTAMP" +
                    ") TIMESTAMP(ts) PARTITION BY DAY WAL");

            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(table)
                        .byteColumn("from_byte", (byte) 42)
                        .floatColumn("from_float", 1.5f)
                        .intColumn("from_int", 42)
                        .longColumn("from_long", 42)
                        .shortColumn("from_short", (short) 42)
                        .stringColumn("from_string", "3.14")
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("count\n1\n");
        });
    }

    @Test
    public void testCoercionToDoubleArrayErrors() throws Exception {
        runInContext((port) -> {
            execute("CREATE TABLE test_da_int_err (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE test_da_str_err (v STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE test_da_sym_err (v SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE test_da_ts_err (v TIMESTAMP, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            try (QwpWebSocketSender sender = connectWs(port)) {
                assertSchemaError(LineSenderSchemaException.Reason.INVALID_VALUE,
                        () -> sender.table("test_da_int_err").doubleArray("v", new double[]{1.0, 2.0}),
                        "table=test_da_int_err", "column=v", "inputType=DOUBLE_ARRAY", "targetType=INT");
                assertSchemaError(LineSenderSchemaException.Reason.INVALID_VALUE,
                        () -> sender.table("test_da_str_err").doubleArray("v", new double[]{1.0, 2.0}),
                        "table=test_da_str_err", "column=v", "inputType=DOUBLE_ARRAY", "targetType=STRING");
                assertSchemaError(LineSenderSchemaException.Reason.INVALID_VALUE,
                        () -> sender.table("test_da_sym_err").doubleArray("v", new double[]{1.0, 2.0}),
                        "table=test_da_sym_err", "column=v", "inputType=DOUBLE_ARRAY", "targetType=SYMBOL");
                assertSchemaError(LineSenderSchemaException.Reason.INVALID_VALUE,
                        () -> sender.table("test_da_ts_err").doubleArray("v", new double[]{1.0, 2.0}),
                        "table=test_da_ts_err", "column=v", "inputType=DOUBLE_ARRAY", "targetType=TIMESTAMP");
            }
        });
    }

    @Test
    public void testCoercionToDoubleArrayFromStringError() throws Exception {
        runInContext((port) -> {
            execute("CREATE TABLE test_da_from_str (v DOUBLE[], ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            try (QwpWebSocketSender sender = connectWs(port)) {
                assertSchemaError(LineSenderSchemaException.Reason.INVALID_VALUE,
                        () -> sender.table("test_da_from_str").stringColumn("v", "not an array"),
                        "table=test_da_from_str", "column=v", "inputType=STRING", "targetType=DOUBLE[]");
            }
        });
    }

    @Test
    public void testArrayDimensionalityMismatchRejected() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_arr_dim_err";
            execute("CREATE TABLE " + table + " (v DOUBLE[], ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            try (QwpWebSocketSender sender = connectWs(port)) {
                assertSchemaError(LineSenderSchemaException.Reason.INVALID_VALUE,
                        () -> sender.table(table).doubleArray("v", new double[][]{{1.0, 2.0}, {3.0, 4.0}}),
                        "table=" + table, "column=v", "inputType=DOUBLE_ARRAY",
                        "sourceDims=2", "targetDims=1");
                sender.doubleArray("v", new double[]{5.0, 6.0}).at(1_000_000, ChronoUnit.MICROS);
                sender.flush();
            }
            drainWalQueue();
            assertQuery("select v from " + table).noLeakCheck().expectSize().returns("v\n[5.0,6.0]\n");
        });
    }

    @Test
    public void testArrayBatchDimensionalityMismatchRejected() throws Exception {
        runInContext((port) -> {
            String existing = "test_qwp_arr_batch_dim_existing";
            execute("CREATE TABLE " + existing + " (v DOUBLE[], ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            String autoCreate = "test_qwp_arr_batch_dim_autocreate";
            try (QwpWebSocketSender sender = connectWs(port, 0, 0,
                    TimeUnit.MILLISECONDS.toNanos(Integer.MAX_VALUE - 1L))) {
                sender.table(existing).doubleArray("v", new double[]{1.0, 2.0})
                        .at(1_000_000, ChronoUnit.MICROS);
                assertSchemaError(LineSenderSchemaException.Reason.INVALID_VALUE,
                        () -> sender.table(existing).doubleArray("v", new double[][]{{3.0, 4.0}}),
                        "table=" + existing, "column=v", "sourceDims=2", "targetDims=1");

                sender.table(autoCreate).doubleArray("v", new double[]{5.0, 6.0})
                        .at(2_000_000, ChronoUnit.MICROS);
                assertSchemaError(LineSenderSchemaException.Reason.UNSUPPORTED_FEATURE,
                        () -> sender.table(autoCreate).doubleArray("v", new double[][]{{7.0, 8.0}}),
                        "table=" + autoCreate, "column=v", "sourceDims=2", "inferredDims=1");
                sender.flush();
            }
            drainWalQueue();
            assertQuery("select v from " + existing).noLeakCheck().expectSize().returns("v\n[1.0,2.0]\n");
            assertQuery("select v from " + autoCreate).noLeakCheck().expectSize().returns("v\n[5.0,6.0]\n");
        });
    }

    @Test
    public void testCoercionToDoubleErrors() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_coerce_double_err";
            execute("CREATE TABLE " + table + " (v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");

            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).charColumn("v", 'A').at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).long256Column("v", 1, 0, 0, 0).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).symbol("v", "hello").at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).timestampColumn("v", 1_645_747_200_000_000L, ChronoUnit.MICROS).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> {
                        UUID uuid = UUID.fromString("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11");
                        s.table(t).uuidColumn("v", uuid.getLeastSignificantBits(), uuid.getMostSignificantBits()).at(1_000_000, ChronoUnit.MICROS);
                    });
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).stringColumn("v", "not_a_number").at(1_000_000, ChronoUnit.MICROS));
        });
    }

    @Test
    public void testCoercionToFloat() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_coerce_to_float";
            execute("CREATE TABLE " + table + " (" +
                    "from_byte FLOAT, from_double FLOAT, from_int FLOAT, from_long FLOAT, from_short FLOAT, from_string FLOAT, ts TIMESTAMP" +
                    ") TIMESTAMP(ts) PARTITION BY DAY WAL");

            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(table)
                        .byteColumn("from_byte", (byte) 7)
                        .doubleColumn("from_double", 1.5)
                        .intColumn("from_int", 42)
                        .longColumn("from_long", 1000)
                        .shortColumn("from_short", (short) 42)
                        .stringColumn("from_string", "3.14")
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("count\n1\n");
        });
    }

    @Test
    public void testCoercionToFloatErrors() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_coerce_float_err";
            execute("CREATE TABLE " + table + " (v FLOAT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");

            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).charColumn("v", 'A').at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).long256Column("v", 1, 0, 0, 0).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).symbol("v", "hello").at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).timestampColumn("v", 1_645_747_200_000_000L, ChronoUnit.MICROS).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> {
                        UUID uuid = UUID.fromString("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11");
                        s.table(t).uuidColumn("v", uuid.getLeastSignificantBits(), uuid.getMostSignificantBits()).at(1_000_000, ChronoUnit.MICROS);
                    });
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).stringColumn("v", "not_a_number").at(1_000_000, ChronoUnit.MICROS));
        });
    }

    @Test
    public void testCoercionToGeoHash() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_coerce_to_geohash";
            execute("CREATE TABLE " + table + " (" +
                    "from_string GEOHASH(5c), ts TIMESTAMP" +
                    ") TIMESTAMP(ts) PARTITION BY DAY WAL");

            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(table)
                        .stringColumn("from_string", "s24se")
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("count\n1\n");
            assertQuery("SELECT from_string FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("""
                            from_string
                            s24se
                            """);
        });
    }

    @Test
    public void testCoercionToGeoHashErrors() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_coerce_geohash_err";
            execute("CREATE TABLE " + table + " (v GEOHASH(5c), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");

            try (QwpWebSocketSender sender = connectWs(port)) {
                assertUnsupportedGeoHash(() -> sender.table(table).boolColumn("v", true), table, "BOOLEAN");
                assertUnsupportedGeoHash(() -> sender.table(table).byteColumn("v", (byte) 1), table, "BYTE");
                assertUnsupportedGeoHash(() -> sender.table(table).doubleColumn("v", 3.14), table, "DOUBLE");
                assertUnsupportedGeoHash(() -> sender.table(table).floatColumn("v", 1.5f), table, "FLOAT");
                assertUnsupportedGeoHash(() -> sender.table(table).intColumn("v", 1), table, "INT");
                assertUnsupportedGeoHash(() -> sender.table(table).longColumn("v", 1L), table, "LONG");
                assertUnsupportedGeoHash(
                        () -> sender.table(table).long256Column("v", 1, 0, 0, 0),
                        table,
                        "LONG256"
                );
                assertUnsupportedGeoHash(() -> sender.table(table).shortColumn("v", (short) 1), table, "SHORT");
                assertUnsupportedGeoHash(() -> sender.table(table).symbol("v", "hello"), table, "SYMBOL");
                assertUnsupportedGeoHash(
                        () -> sender.table(table).timestampColumn("v", 1_645_747_200_000_000L, ChronoUnit.MICROS),
                        table,
                        "TIMESTAMP"
                );
                UUID uuid = UUID.fromString("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11");
                assertUnsupportedGeoHash(
                        () -> sender.table(table).uuidColumn(
                                "v",
                                uuid.getLeastSignificantBits(),
                                uuid.getMostSignificantBits()
                        ),
                        table,
                        "UUID"
                );
                assertSchemaError(LineSenderSchemaException.Reason.INVALID_VALUE,
                        () -> sender.table(table).stringColumn("v", "!!!"),
                        "table=" + table,
                        "column=v",
                        "inputType=STRING",
                        "targetType=GEOHASH",
                        "invalid GEOHASH text"
                );

                sender.table(table).stringColumn("v", "s24se").at(1_000_000, ChronoUnit.MICROS);
                sender.flush();
            }
            drainWalQueue();
            assertQuery("SELECT v FROM " + table).noLeakCheck().expectSize().returns("v\ns24se\n");
        });
    }

    @Test
    public void testCoercionToInt() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_coerce_to_int";
            execute("CREATE TABLE " + table + " (" +
                    "from_byte INT, from_double INT, from_float INT, from_long INT, from_short INT, from_string INT, ts TIMESTAMP" +
                    ") TIMESTAMP(ts) PARTITION BY DAY WAL");

            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(table)
                        .byteColumn("from_byte", (byte) 42)
                        .doubleColumn("from_double", 100_000.0)
                        .floatColumn("from_float", 42.0f)
                        .longColumn("from_long", 42)
                        .shortColumn("from_short", (short) 42)
                        .stringColumn("from_string", "42")
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("count\n1\n");
            assertQuery("SELECT from_byte, from_double, from_float, from_long, from_short, from_string FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("""
                            from_byte\tfrom_double\tfrom_float\tfrom_long\tfrom_short\tfrom_string
                            42\t100000\t42\t42\t42\t42
                            """);
        });
    }

    @Test
    public void testCoercionToIntErrors() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_coerce_int_err";
            execute("CREATE TABLE " + table + " (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");

            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).charColumn("v", 'A').at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).doubleColumn("v", 3.14).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).floatColumn("v", 3.14f).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).longColumn("v", (long) Integer.MAX_VALUE + 1).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).long256Column("v", 1, 0, 0, 0).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).symbol("v", "hello").at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).timestampColumn("v", 1_645_747_200_000_000L, ChronoUnit.MICROS).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> {
                        UUID uuid = UUID.fromString("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11");
                        s.table(t).uuidColumn("v", uuid.getLeastSignificantBits(), uuid.getMostSignificantBits()).at(1_000_000, ChronoUnit.MICROS);
                    });
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).stringColumn("v", "not_a_number").at(1_000_000, ChronoUnit.MICROS));
        });
    }

    @Test
    public void testCoercionToLong() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_coerce_to_long";
            execute("CREATE TABLE " + table + " (" +
                    "from_byte LONG, from_double LONG, from_float LONG, from_int LONG, from_short LONG, from_string LONG, ts TIMESTAMP" +
                    ") TIMESTAMP(ts) PARTITION BY DAY WAL");

            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(table)
                        .byteColumn("from_byte", (byte) 42)
                        .doubleColumn("from_double", 42.0)
                        .floatColumn("from_float", 1000.0f)
                        .intColumn("from_int", 42)
                        .shortColumn("from_short", (short) 42)
                        .stringColumn("from_string", "1000000000000")
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("count\n1\n");
            assertQuery("SELECT from_byte, from_double, from_float, from_int, from_short, from_string FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("""
                            from_byte\tfrom_double\tfrom_float\tfrom_int\tfrom_short\tfrom_string
                            42\t42\t1000\t42\t42\t1000000000000
                            """);
        });
    }

    @Test
    public void testCoercionToLong256() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_coerce_to_long256";
            execute("CREATE TABLE " + table + " (" +
                    "from_string LONG256, ts TIMESTAMP" +
                    ") TIMESTAMP(ts) PARTITION BY DAY WAL");

            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(table)
                        .stringColumn("from_string", "0x04000000000000000300000000000000020000000000000001")
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("count\n1\n");
            assertQuery("SELECT from_string FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("""
                            from_string
                            0x04000000000000000300000000000000020000000000000001
                            """);
        });
    }

    @Test
    public void testCoercionToLong256Errors() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_coerce_long256_err";
            execute("CREATE TABLE " + table + " (v LONG256, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");

            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).boolColumn("v", true).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).byteColumn("v", (byte) 1).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).charColumn("v", 'A').at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).doubleColumn("v", 3.14).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).floatColumn("v", 1.5f).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).intColumn("v", 1).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).longColumn("v", 1L).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).shortColumn("v", (short) 1).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).symbol("v", "hello").at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).timestampColumn("v", 1_645_747_200_000_000L, ChronoUnit.MICROS).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> {
                        UUID uuid = UUID.fromString("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11");
                        s.table(t).uuidColumn("v", uuid.getLeastSignificantBits(), uuid.getMostSignificantBits()).at(1_000_000, ChronoUnit.MICROS);
                    });
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).stringColumn("v", "not_a_long256").at(1_000_000, ChronoUnit.MICROS));
        });
    }

    @Test
    public void testCoercionToLongErrors() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_coerce_long_err";
            execute("CREATE TABLE " + table + " (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");

            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).charColumn("v", 'A').at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).long256Column("v", 1, 0, 0, 0).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).symbol("v", "hello").at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).timestampColumn("v", 1_645_747_200_000_000L, ChronoUnit.MICROS).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> {
                        UUID uuid = UUID.fromString("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11");
                        s.table(t).uuidColumn("v", uuid.getLeastSignificantBits(), uuid.getMostSignificantBits()).at(1_000_000, ChronoUnit.MICROS);
                    });
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).stringColumn("v", "not_a_number").at(1_000_000, ChronoUnit.MICROS));
        });
    }

    @Test
    public void testCoercionToShort() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_coerce_to_short";
            execute("CREATE TABLE " + table + " (" +
                    "from_byte SHORT, from_double SHORT, from_float SHORT, from_int SHORT, from_long SHORT, from_string SHORT, ts TIMESTAMP" +
                    ") TIMESTAMP(ts) PARTITION BY DAY WAL");

            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(table)
                        .byteColumn("from_byte", (byte) 42)
                        .doubleColumn("from_double", 100.0)
                        .floatColumn("from_float", 42.0f)
                        .intColumn("from_int", 1000)
                        .longColumn("from_long", 42)
                        .stringColumn("from_string", "42")
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("count\n1\n");
            assertQuery("SELECT from_byte, from_double, from_float, from_int, from_long, from_string FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("""
                            from_byte\tfrom_double\tfrom_float\tfrom_int\tfrom_long\tfrom_string
                            42\t100\t42\t1000\t42\t42
                            """);
        });
    }

    @Test
    public void testCoercionToShortErrors() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_coerce_short_err";
            execute("CREATE TABLE " + table + " (v SHORT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");

            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).charColumn("v", 'A').at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).intColumn("v", 40_000).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).longColumn("v", 40_000L).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).long256Column("v", 1, 0, 0, 0).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).symbol("v", "hello").at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).timestampColumn("v", 1_645_747_200_000_000L, ChronoUnit.MICROS).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> {
                        UUID uuid = UUID.fromString("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11");
                        s.table(t).uuidColumn("v", uuid.getLeastSignificantBits(), uuid.getMostSignificantBits()).at(1_000_000, ChronoUnit.MICROS);
                    });
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).stringColumn("v", "not_a_number").at(1_000_000, ChronoUnit.MICROS));
        });
    }

    @Test
    public void testCoercionToString() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_coerce_to_string";
            execute("CREATE TABLE " + table + " (" +
                    "from_bool STRING, from_byte STRING, from_char STRING, from_decimal STRING, " +
                    "from_double STRING, from_float STRING, from_int STRING, from_long STRING, " +
                    "from_long256 STRING, from_symbol STRING, from_timestamp STRING, from_uuid STRING, ts TIMESTAMP" +
                    ") TIMESTAMP(ts) PARTITION BY DAY WAL");

            UUID uuid = UUID.fromString("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11");
            long tsMicros = 1_645_747_200_000_000L;

            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(table)
                        .boolColumn("from_bool", true)
                        .byteColumn("from_byte", (byte) 42)
                        .charColumn("from_char", 'Z')
                        .doubleColumn("from_double", 3.14)
                        .floatColumn("from_float", 1.5f)
                        .intColumn("from_int", 42)
                        .longColumn("from_long", 42)
                        .long256Column("from_long256", 1, 2, 3, 4)
                        .symbol("from_symbol", "sym_val")
                        .timestampColumn("from_timestamp", tsMicros, ChronoUnit.MICROS)
                        .uuidColumn("from_uuid", uuid.getLeastSignificantBits(), uuid.getMostSignificantBits())
                        .decimalColumn("from_decimal", Decimal64.fromLong(12_345, 2))
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("count\n1\n");
            assertQuery("SELECT from_bool, from_byte, from_char, from_decimal, from_symbol FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("""
                            from_bool\tfrom_byte\tfrom_char\tfrom_decimal\tfrom_symbol
                            true\t42\tZ\t123.45\tsym_val
                            """);
            assertQuery("SELECT from_uuid, from_timestamp FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("""
                            from_uuid\tfrom_timestamp
                            a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11\t2022-02-25T00:00:00.000Z
                            """);
        });
    }

    @Test
    public void testCharToTextPreservesUnicode() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_char_to_text_unicode";
            execute("CREATE TABLE " + table + " (s STRING, v VARCHAR, ts TIMESTAMP) " +
                    "TIMESTAMP(ts) PARTITION BY DAY WAL");

            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(table)
                        .charColumn("s", '\u03a9')
                        .charColumn("v", '\u03a9')
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT s, v FROM " + table)
                    .noLeakCheck()
                    .expectSize().returns("""
                            s\tv
                            Ω\tΩ
                            """);
        });
    }

    @Test
    public void testSchemaAwareConversionToStringAndVarcharFromIPv4() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_ipv4_to_string_varchar";
            // Schema mode formats IPv4 values on the client and sends native
            // text wire data to pre-existing STRING and VARCHAR columns.
            execute("CREATE TABLE " + table + " ("
                    + "addr_str STRING, addr_vc VARCHAR, ts TIMESTAMP"
                    + ") TIMESTAMP(ts) PARTITION BY DAY WAL");

            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(table)
                        .ipv4Column("addr_str", 0xC0A80101)         // 192.168.1.1
                        .ipv4Column("addr_vc", 0xC0A80101)
                        .at(1_000_000, ChronoUnit.MICROS);
                // Packed zero becomes a bitmap NULL for both text targets.
                sender.table(table)
                        .ipv4Column("addr_str", 0)
                        .ipv4Column("addr_vc", 0)
                        .at(2_000_000, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT coalesce(addr_str, 'null') s, coalesce(addr_vc, 'null') v"
                    + " FROM " + table + " ORDER BY ts")
                    .noLeakCheck()
                    .returnsOnce("""
                            s\tv
                            192.168.1.1\t192.168.1.1
                            null\tnull
                            """);
        });
    }

    @Test
    public void testSchemaModePreservesUuidAndLong256NullsForTextTargets() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_uuid_long256_null_to_string";
            // In schema mode the client maps each native NULL sentinel to an
            // explicit wire NULL for STRING and VARCHAR targets. This pins all
            // four cells of the {UUID, LONG256} x {STRING, VARCHAR} matrix.
            execute("CREATE TABLE " + table + " (" +
                    "uuid_str STRING, uuid_vc VARCHAR, " +
                    "l256_str STRING, l256_vc VARCHAR, " +
                    "ts TIMESTAMP" +
                    ") TIMESTAMP(ts) PARTITION BY DAY WAL");

            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(table)
                        // UUID NULL is (LONG_NULL, LONG_NULL) per Uuid.isNull.
                        .uuidColumn("uuid_str", Long.MIN_VALUE, Long.MIN_VALUE)
                        .uuidColumn("uuid_vc", Long.MIN_VALUE, Long.MIN_VALUE)
                        // LONG256 NULL is all four longs == LONG_NULL per
                        // Long256Impl.NULL_LONG256 static init.
                        .long256Column("l256_str", Long.MIN_VALUE, Long.MIN_VALUE, Long.MIN_VALUE, Long.MIN_VALUE)
                        .long256Column("l256_vc", Long.MIN_VALUE, Long.MIN_VALUE, Long.MIN_VALUE, Long.MIN_VALUE)
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("count\n1\n");
            assertQuery("SELECT uuid_str IS NULL AS u_s, uuid_vc IS NULL AS u_v,"
                    + " l256_str IS NULL AS l_s, l256_vc IS NULL AS l_v FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("""
                            u_s\tu_v\tl_s\tl_v
                            true\ttrue\ttrue\ttrue
                            """);
        });
    }

    @Test
    public void testCoercionToSymbol() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_coerce_to_symbol";
            execute("CREATE TABLE " + table + " (" +
                    "from_byte SYMBOL, from_double SYMBOL, from_float SYMBOL, from_int SYMBOL, from_long SYMBOL, from_short SYMBOL, from_string SYMBOL, ts TIMESTAMP" +
                    ") TIMESTAMP(ts) PARTITION BY DAY WAL");

            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(table)
                        .byteColumn("from_byte", (byte) 42)
                        .doubleColumn("from_double", 3.14)
                        .floatColumn("from_float", 1.5f)
                        .intColumn("from_int", 42)
                        .longColumn("from_long", 42)
                        .shortColumn("from_short", (short) 42)
                        .stringColumn("from_string", "hello")
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("count\n1\n");
        });
    }

    @Test
    public void testCoercionToSymbolErrors() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_coerce_symbol_err";
            execute("CREATE TABLE " + table + " (v SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");

            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).boolColumn("v", true).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).charColumn("v", 'A').at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).decimalColumn("v", Decimal64.fromLong(100, 2)).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).long256Column("v", 1, 0, 0, 0).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).timestampColumn("v", 1_645_747_200_000_000L, ChronoUnit.MICROS).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> {
                        UUID uuid = UUID.fromString("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11");
                        s.table(t).uuidColumn("v", uuid.getLeastSignificantBits(), uuid.getMostSignificantBits()).at(1_000_000, ChronoUnit.MICROS);
                    });
        });
    }

    @Test
    public void testCoercionToTimestamp() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_coerce_to_timestamp";
            execute("CREATE TABLE " + table + " (" +
                    "from_byte TIMESTAMP, from_int TIMESTAMP, from_long TIMESTAMP, from_short TIMESTAMP, from_string TIMESTAMP, ts TIMESTAMP" +
                    ") TIMESTAMP(ts) PARTITION BY DAY WAL");

            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(table)
                        .byteColumn("from_byte", (byte) 0)
                        .intColumn("from_int", 1_000_000)
                        .longColumn("from_long", 1_000_000L)
                        .shortColumn("from_short", (short) 0)
                        .stringColumn("from_string", "2022-02-25T00:00:00.000000Z")
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("count\n1\n");
            assertQuery("SELECT from_byte, from_int, from_long, from_short, from_string FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("""
                            from_byte\tfrom_int\tfrom_long\tfrom_short\tfrom_string
                            1970-01-01T00:00:00.000000Z\t1970-01-01T00:00:01.000000Z\t1970-01-01T00:00:01.000000Z\t1970-01-01T00:00:00.000000Z\t2022-02-25T00:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testCoercionToTimestampErrors() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_coerce_timestamp_err";
            execute("CREATE TABLE " + table + " (v TIMESTAMP, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");

            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).boolColumn("v", true).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).charColumn("v", 'A').at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).decimalColumn("v", Decimal64.fromLong(100, 2)).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).doubleColumn("v", 3.14).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).floatColumn("v", 1.5f).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).long256Column("v", 1, 0, 0, 0).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).symbol("v", "hello").at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> {
                        UUID uuid = UUID.fromString("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11");
                        s.table(t).uuidColumn("v", uuid.getLeastSignificantBits(), uuid.getMostSignificantBits()).at(1_000_000, ChronoUnit.MICROS);
                    });
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).stringColumn("v", "not_a_timestamp").at(1_000_000, ChronoUnit.MICROS));
        });
    }

    @Test
    public void testCoercionToTimestampNs() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_coerce_to_timestamp_ns";
            execute("CREATE TABLE " + table + " (" +
                    "from_string TIMESTAMP_NS, ts TIMESTAMP" +
                    ") TIMESTAMP(ts) PARTITION BY DAY WAL");

            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(table)
                        .stringColumn("from_string", "2022-02-25T00:00:00.000000Z")
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("count\n1\n");
            assertQuery("SELECT from_string FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("""
                            from_string
                            2022-02-25T00:00:00.000000000Z
                            """);
        });
    }

    @Test
    public void testCoercionToTimestampNsErrors() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_coerce_ts_ns_err";
            execute("CREATE TABLE " + table + " (v TIMESTAMP_NS, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");

            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).boolColumn("v", true).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).symbol("v", "hello").at(1_000_000, ChronoUnit.MICROS));
        });
    }

    @Test
    public void testCoercionToUuid() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_coerce_to_uuid";
            execute("CREATE TABLE " + table + " (" +
                    "from_string UUID, ts TIMESTAMP" +
                    ") TIMESTAMP(ts) PARTITION BY DAY WAL");

            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(table)
                        .stringColumn("from_string", "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11")
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("count\n1\n");
            assertQuery("SELECT from_string FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("""
                            from_string
                            a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11
                            """);
        });
    }

    @Test
    public void testCoercionToUuidErrors() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_coerce_uuid_err";
            execute("CREATE TABLE " + table + " (v UUID, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");

            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).boolColumn("v", true).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).byteColumn("v", (byte) 1).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).charColumn("v", 'A').at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).doubleColumn("v", 3.14).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).floatColumn("v", 1.5f).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).intColumn("v", 1).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).longColumn("v", 1L).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).long256Column("v", 1, 0, 0, 0).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).shortColumn("v", (short) 1).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).symbol("v", "hello").at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).timestampColumn("v", 1_645_747_200_000_000L, ChronoUnit.MICROS).at(1_000_000, ChronoUnit.MICROS));
            assertLocalSchemaError(port, table,
                    (s, t) -> s.table(t).stringColumn("v", "not-a-uuid").at(1_000_000, ChronoUnit.MICROS));
        });
    }

    @Test
    public void testCoercionToVarchar() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_coerce_to_varchar";
            execute("CREATE TABLE " + table + " (" +
                    "from_bool VARCHAR, from_byte VARCHAR, from_char VARCHAR, from_decimal VARCHAR, " +
                    "from_double VARCHAR, from_float VARCHAR, from_int VARCHAR, from_long VARCHAR, " +
                    "from_long256 VARCHAR, from_symbol VARCHAR, from_timestamp VARCHAR, from_uuid VARCHAR, from_string VARCHAR, ts TIMESTAMP" +
                    ") TIMESTAMP(ts) PARTITION BY DAY WAL");

            UUID uuid = UUID.fromString("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11");
            long tsMicros = 1_645_747_200_000_000L;

            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(table)
                        .boolColumn("from_bool", true)
                        .byteColumn("from_byte", (byte) 42)
                        .charColumn("from_char", 'Z')
                        .doubleColumn("from_double", 3.14)
                        .floatColumn("from_float", 1.5f)
                        .intColumn("from_int", 42)
                        .longColumn("from_long", 42)
                        .long256Column("from_long256", 1, 2, 3, 4)
                        .symbol("from_symbol", "sym_val")
                        .timestampColumn("from_timestamp", tsMicros, ChronoUnit.MICROS)
                        .uuidColumn("from_uuid", uuid.getLeastSignificantBits(), uuid.getMostSignificantBits())
                        .stringColumn("from_string", "hello")
                        .decimalColumn("from_decimal", Decimal64.fromLong(12_345, 2))
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("count\n1\n");
            assertQuery("SELECT from_bool, from_byte, from_char, from_decimal, from_symbol, from_string FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("""
                            from_bool\tfrom_byte\tfrom_char\tfrom_decimal\tfrom_symbol\tfrom_string
                            true\t42\tZ\t123.45\tsym_val\thello
                            """);
            assertQuery("SELECT from_uuid, from_timestamp FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("""
                            from_uuid\tfrom_timestamp
                            a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11\t2022-02-25T00:00:00.000Z
                            """);
        });
    }

    @Test
    public void testCoercionToVarcharFromArrayError() throws Exception {
        runInContext((port) -> {
            execute("CREATE TABLE test_vc_arr_err (v VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            try (QwpWebSocketSender sender = connectWs(port)) {
                assertSchemaError(LineSenderSchemaException.Reason.INVALID_VALUE,
                        () -> sender.table("test_vc_arr_err").doubleArray("v", new double[]{1.0}),
                        "table=test_vc_arr_err", "column=v", "inputType=DOUBLE_ARRAY", "targetType=VARCHAR");
            }
        });
    }

    @Test
    public void testConcurrentSenders_differentTables() throws Exception {
        runInContext((port) -> {
            int senderCount = 3;
            int rowsPerSender = 1000;
            int autoFlushRows = 10;
            CyclicBarrier barrier = new CyclicBarrier(senderCount);
            AtomicReference<Throwable> error = new AtomicReference<>();

            Thread[] threads = new Thread[senderCount];
            for (int s = 0; s < senderCount; s++) {
                final int senderIdx = s;
                threads[s] = new Thread(() -> {
                    try (QwpWebSocketSender sender = connectWs(port,
                            autoFlushRows,
                            1024 * 1024,
                            100_000_000L)) {
                        barrier.await();
                        for (int i = 0; i < rowsPerSender; i++) {
                            sender.table("concurrent_diff_" + senderIdx)
                                    .longColumn("id", i)
                                    .at(1_000_000_000_000L + i * 1000L, ChronoUnit.MICROS);
                        }
                        sender.flush();
                    } catch (Throwable t) {
                        error.compareAndSet(null, t);
                    }
                });
                threads[s].start();
            }

            for (Thread t : threads) {
                t.join();
            }
            if (error.get() != null) {
                throw new RuntimeException("sender thread failed", error.get());
            }

            for (int s = 0; s < senderCount; s++) {
                drainWalQueue();
                assertQuery("SELECT count() FROM concurrent_diff_" + s)
                        .noLeakCheck()
                        .returnsOnce("count\n" + rowsPerSender + "\n");
            }
        });
    }

    @Test
    public void testConcurrentSenders_sameTable() throws Exception {
        runInContext((port) -> {
            int senderCount = 3;
            int rowsPerSender = 1000;
            int autoFlushRows = 10;
            CyclicBarrier barrier = new CyclicBarrier(senderCount);
            AtomicReference<Throwable> error = new AtomicReference<>();

            Thread[] threads = new Thread[senderCount];
            for (int s = 0; s < senderCount; s++) {
                final int senderIdx = s;
                threads[s] = new Thread(() -> {
                    try (QwpWebSocketSender sender = connectWs(port,
                            autoFlushRows,
                            1024 * 1024,
                            100_000_000L)) {
                        barrier.await();
                        for (int i = 0; i < rowsPerSender; i++) {
                            sender.table("concurrent_same")
                                    .longColumn("sender_id", senderIdx)
                                    .longColumn("row_id", i)
                                    .at(1_000_000_000_000L + senderIdx * 1_000_000L + i * 1000L, ChronoUnit.MICROS);
                        }
                        sender.flush();
                    } catch (Throwable t) {
                        error.compareAndSet(null, t);
                    }
                });
                threads[s].start();
            }

            for (Thread t : threads) {
                t.join();
            }
            if (error.get() != null) {
                throw new RuntimeException("sender thread failed", error.get());
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM concurrent_same")
                    .noLeakCheck()
                    .returnsOnce("count\n" + (senderCount * rowsPerSender) + "\n");
            // Verify each sender contributed its rows
            for (int s = 0; s < senderCount; s++) {
                assertQuery("SELECT count() FROM concurrent_same WHERE sender_id = " + s)
                        .noLeakCheck()
                        .returnsOnce("count\n" + rowsPerSender + "\n");
            }
        });
    }

    // Covers the binary double-to-DECIMAL conversion under concurrent senders.
    // The QWP WebSocket path uses a per-connection QwpWalAppender, so this is
    // correctness coverage of the conversion, not a repro of the cross-worker
    // scratch race fixed in the ILP/TCP path; that race is reproduced by
    // LineTcpWalDecimalConcurrencyTest.
    @Test
    public void testConcurrentSenders_sameTable_doubleToDecimal() throws Exception {
        sendChunk = Integer.MAX_VALUE;
        recvChunk = Integer.MAX_VALUE;
        runInContext((port) -> {
            String table = "concurrent_decimal";
            execute("CREATE TABLE " + table + " (" +
                    "sender_id LONG, " +
                    "row_id LONG, " +
                    "variant LONG, " +
                    "price DECIMAL(38,18), " +
                    "quantity DECIMAL(38,18), " +
                    "ts TIMESTAMP" +
                    ") TIMESTAMP(ts) PARTITION BY DAY WAL");

            int senderCount = 16;
            int rowsPerSender = 5000;
            int autoFlushRows = 100;
            double[] prices = {1.25, 2.5, 999999.875, 12345.125};
            double[] quantities = {1024.5, 2048.25, 4096.125, 8192.875};
            CyclicBarrier barrier = new CyclicBarrier(senderCount);
            AtomicReference<Throwable> error = new AtomicReference<>();

            Thread[] threads = new Thread[senderCount];
            for (int s = 0; s < senderCount; s++) {
                final int senderIdx = s;
                threads[s] = new Thread(() -> {
                    try (QwpWebSocketSender sender = connectWs(port,
                            autoFlushRows,
                            1024 * 1024,
                            100_000_000L)) {
                        barrier.await();
                        for (int i = 0; i < rowsPerSender; i++) {
                            int variant = (senderIdx + i) & 3;
                            sender.table(table)
                                    .longColumn("sender_id", senderIdx)
                                    .longColumn("row_id", i)
                                    .longColumn("variant", variant)
                                    .doubleColumn("price", prices[variant])
                                    .doubleColumn("quantity", quantities[variant])
                                    .at(1_000_000_000_000L + senderIdx * 1_000_000L + i * 1000L, ChronoUnit.MICROS);
                        }
                        sender.flush();
                    } catch (Throwable t) {
                        error.compareAndSet(null, t);
                    }
                });
                threads[s].start();
            }

            for (Thread t : threads) {
                t.join();
            }
            if (error.get() != null) {
                throw new RuntimeException("sender thread failed", error.get());
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM " + table)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n" + (senderCount * rowsPerSender) + "\n");
            assertQuery(
                    "SELECT count() FROM " + table + " WHERE " +
                            "(variant = 0 AND (price != 1.25::decimal(38,18) OR quantity != 1024.5::decimal(38,18))) OR " +
                            "(variant = 1 AND (price != 2.5::decimal(38,18) OR quantity != 2048.25::decimal(38,18))) OR " +
                            "(variant = 2 AND (price != 999999.875::decimal(38,18) OR quantity != 4096.125::decimal(38,18))) OR " +
                            "(variant = 3 AND (price != 12345.125::decimal(38,18) OR quantity != 8192.875::decimal(38,18)))"
            )
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n0\n");
        });
    }

    @Test
    public void testConcurrentSenders_sameTable_sameSymbols() throws Exception {
        runInContext((port) -> {
            int senderCount = 3;
            int rowsPerSender = 1000;
            int autoFlushRows = 10;
            String[] symbols = {"alpha", "beta", "gamma"};
            CyclicBarrier barrier = new CyclicBarrier(senderCount);
            AtomicReference<Throwable> error = new AtomicReference<>();

            Thread[] threads = new Thread[senderCount];
            for (int s = 0; s < senderCount; s++) {
                final int senderIdx = s;
                threads[s] = new Thread(() -> {
                    try (QwpWebSocketSender sender = connectWs(port,
                            autoFlushRows,
                            1024 * 1024,
                            100_000_000L)) {
                        barrier.await();
                        for (int i = 0; i < rowsPerSender; i++) {
                            // All senders use the same set of symbol values
                            sender.table("concurrent_sym")
                                    .symbol("sym", symbols[i % symbols.length])
                                    .longColumn("sender_id", senderIdx)
                                    .longColumn("row_id", i)
                                    .at(1_000_000_000_000L + senderIdx * 1_000_000L + i * 1000L, ChronoUnit.MICROS);
                        }
                        sender.flush();
                    } catch (Throwable t) {
                        error.compareAndSet(null, t);
                    }
                });
                threads[s].start();
            }

            for (Thread t : threads) {
                t.join();
            }
            if (error.get() != null) {
                throw new RuntimeException("sender thread failed", error.get());
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM concurrent_sym")
                    .noLeakCheck()
                    .returnsOnce("count\n" + (senderCount * rowsPerSender) + "\n");
            // Verify all 3 symbol values are present
            assertQuery("SELECT count_distinct(sym) FROM concurrent_sym")
                    .noLeakCheck()
                    .returnsOnce("count_distinct\n" + symbols.length + "\n");
            // Verify each sender contributed its rows
            for (int s = 0; s < senderCount; s++) {
                assertQuery("SELECT count() FROM concurrent_sym WHERE sender_id = " + s)
                        .noLeakCheck()
                        .returnsOnce("count\n" + rowsPerSender + "\n");
            }
        });
    }

    @Test
    public void testDecimal() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_decimal";

            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(table)
                        .decimalColumn("d", "123.45")
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.table(table)
                        .decimalColumn("d", "-999.99")
                        .at(2_000_000, ChronoUnit.MICROS);
                sender.table(table)
                        .decimalColumn("d", "0.01")
                        .at(3_000_000, ChronoUnit.MICROS);
                sender.table(table)
                        .decimalColumn("d", Decimal256.fromLong(42_000, 2))
                        .at(4_000_000, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("count\n4\n");
        });
    }

    @Test
    public void testDecimalRescale() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_decimal_rescale";
            execute("CREATE TABLE " + table + " (" +
                    "d DECIMAL(10, 4), " +
                    "ts TIMESTAMP" +
                    ") TIMESTAMP(ts) PARTITION BY DAY WAL");

            try (QwpWebSocketSender sender = connectWs(port)) {
                // Send with scale=2, but column expects scale=4 - should rescale
                sender.table(table)
                        .decimalColumn("d", Decimal64.fromLong(12_345, 2))
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("count\n1\n");
            assertQuery("SELECT d FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("""
                            d
                            123.4500
                            """);
        });
    }

    @Test
    public void testDeferredCommitConnectionDropRollsBack() throws Exception {
        runInContext((port) -> {
            // Send deferred messages then close without committing
            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.setDeferCommit(true);
                for (int i = 0; i < 10; i++) {
                    sender.table("defer_drop")
                            .longColumn("id", i)
                            .at(1_000_000_000_000L + i * 1000L, ChronoUnit.MICROS);
                }
                sender.flush();

                // Close without ever clearing the defer flag — server should roll back
            }

            drainWalQueue();

            // Table may not even exist, or if auto-created it should have 0 committed rows.
            // Both are correct rollback outcomes: since the client stopped waiting for
            // acks of uncommitted deferred frames on close (they are withheld by the
            // server on purpose), close() may return before the frames were ever
            // transmitted -- in which case the table is never auto-created and the
            // query throws SqlException instead of failing the row-count assert.
            try {
                assertQuery("SELECT count() FROM defer_drop")
                        .noLeakCheck()
                        .returnsOnce("count\n0\n");
            } catch (AssertionError | io.questdb.griffin.SqlException e) {
                // Table was never created — that's also correct
                if (e.getMessage() == null || !e.getMessage().contains("defer_drop")) {
                    throw e;
                }
            }
        });
    }

    @Test
    public void testDeferredFramesNotAckedUntilCommit() throws Exception {
        runInContext((port) -> {
            try (QwpWebSocketSender sender = connectWs(port)) {
                // 20 deferred frames, flushed one at a time. Before the deferred-ack
                // fix, cumulative OK acks flowed mid-group and the store-and-forward
                // client trimmed slots whose rows the server could still roll back.
                // The ack batch threshold is not what exposes that: each flush lands
                // in its own receive pass, and the server flushes any pending ack
                // when a pass drains, so one frame advancing the watermark is enough.
                sender.setDeferCommit(true);
                for (int i = 0; i < 20; i++) {
                    sender.table("defer_no_ack")
                            .longColumn("id", i)
                            .at(1_000_000_000_000L + i * 1000L, ChronoUnit.MICROS);
                    sender.flush();
                }

                // Grace window: pre-fix an ack reliably arrived here (batch
                // threshold crossed twice). Post-fix NOTHING may be acked --
                // every frame is deferred and uncommitted.
                io.questdb.std.Os.sleep(500);
                Assert.assertEquals("no cumulative OK ack may cover uncommitted deferred frames",
                        -1L, sender.getAckedFsn());

                // The group-closing commit frame's cumulative ack covers the
                // whole group at once.
                sender.setDeferCommit(false);
                sender.table("defer_no_ack")
                        .longColumn("id", 20L)
                        .at(1_000_000_000_000L + 20 * 1000L, ChronoUnit.MICROS);
                sender.flush();

                // 21 frames published as FSNs 0..20; the commit frame is FSN 20
                // and its cumulative ack covers the whole group.
                Assert.assertTrue("group commit ack must cover the whole deferred group",
                        sender.awaitAckedFsn(20L, 10_000));
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM defer_no_ack")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n21\n");
        });
    }

    @Test
    public void testGroupCommitAckFlushesEagerly() throws Exception {
        runInContext((port) -> {
            try (QwpWebSocketSender sender = connectWs(port)) {
                // 3 deferred frames + 1 commit frame = 4 sequences, BELOW the
                // server's ACK_BATCH_SIZE. The ack for the group-closing
                // commit must flush eagerly (hasPendingAck) instead of waiting
                // for the batch cadence -- otherwise the client's transaction
                // confirmation would stall behind unrelated future traffic.
                sender.setDeferCommit(true);
                for (int i = 0; i < 3; i++) {
                    sender.table("defer_eager_ack")
                            .longColumn("id", i)
                            .at(1_000_000_000_000L + i * 1000L, ChronoUnit.MICROS);
                    sender.flush();
                }
                sender.setDeferCommit(false);
                sender.table("defer_eager_ack")
                        .longColumn("id", 3L)
                        .at(1_000_000_000_000L + 3 * 1000L, ChronoUnit.MICROS);
                sender.flush();

                Assert.assertTrue("group commit ack must flush eagerly below the batch threshold",
                        sender.awaitAckedFsn(3L, 10_000));
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM defer_eager_ack")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n4\n");
        });
    }

    @Test
    public void testDeferredCommitEmptyFinalMessage() throws Exception {
        runInContext((port) -> {
            try (QwpWebSocketSender sender = connectWs(port)) {
                // Deferred messages carry all the data
                sender.setDeferCommit(true);
                for (int i = 0; i < 20; i++) {
                    sender.table("defer_empty_final")
                            .longColumn("id", i)
                            .at(1_000_000_000_000L + i * 1000L, ChronoUnit.MICROS);
                }
                sender.flush();

                // Final message without defer flag and with more rows triggers commit
                sender.setDeferCommit(false);
                sender.table("defer_empty_final")
                        .longColumn("id", 99)
                        .at(1_000_000_100_000L, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM defer_empty_final")
                    .noLeakCheck()
                    .returnsOnce("count\n21\n");
        });
    }

    @Test
    public void testDeferredCommitHappyPath() throws Exception {
        runInContext((port) -> {
            try (QwpWebSocketSender sender = connectWs(port)) {
                // Deferred message 1
                sender.setDeferCommit(true);
                for (int i = 0; i < 10; i++) {
                    sender.table("defer_happy")
                            .longColumn("id", i)
                            .at(1_000_000_000_000L + i * 1000L, ChronoUnit.MICROS);
                }
                sender.flush();

                // Deferred message 2
                for (int i = 10; i < 20; i++) {
                    sender.table("defer_happy")
                            .longColumn("id", i)
                            .at(1_000_000_000_000L + i * 1000L, ChronoUnit.MICROS);
                }
                sender.flush();

                // Final committing message
                sender.setDeferCommit(false);
                for (int i = 20; i < 30; i++) {
                    sender.table("defer_happy")
                            .longColumn("id", i)
                            .at(1_000_000_000_000L + i * 1000L, ChronoUnit.MICROS);
                }
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM defer_happy")
                    .noLeakCheck()
                    .returnsOnce("count\n30\n");
            assertQuery("SELECT min(id), max(id) FROM defer_happy")
                    .noLeakCheck()
                    .returnsOnce("min\tmax\n0\t29\n");
        });
    }

    @Test
    public void testDeferredCommitMixedTables() throws Exception {
        runInContext((port) -> {
            try (QwpWebSocketSender sender = connectWs(port)) {
                // Deferred message: rows for two tables
                sender.setDeferCommit(true);
                for (int i = 0; i < 10; i++) {
                    sender.table("defer_mixed_a")
                            .longColumn("id", i)
                            .at(1_000_000_000_000L + i * 1000L, ChronoUnit.MICROS);
                    sender.table("defer_mixed_b")
                            .doubleColumn("value", i * 1.5)
                            .at(1_000_000_000_000L + i * 1000L, ChronoUnit.MICROS);
                }
                sender.flush();

                // Final committing message: more rows for both tables
                sender.setDeferCommit(false);
                for (int i = 10; i < 15; i++) {
                    sender.table("defer_mixed_a")
                            .longColumn("id", i)
                            .at(1_000_000_000_000L + i * 1000L, ChronoUnit.MICROS);
                    sender.table("defer_mixed_b")
                            .doubleColumn("value", i * 1.5)
                            .at(1_000_000_000_000L + i * 1000L, ChronoUnit.MICROS);
                }
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM defer_mixed_a")
                    .noLeakCheck()
                    .returnsOnce("count\n15\n");
            assertQuery("SELECT count() FROM defer_mixed_b")
                    .noLeakCheck()
                    .returnsOnce("count\n15\n");
        });
    }

    @Test
    public void testDeferredCommitMultipleCycles() throws Exception {
        runInContext((port) -> {
            try (QwpWebSocketSender sender = connectWs(port)) {
                // Cycle 1: defer → commit
                sender.setDeferCommit(true);
                for (int i = 0; i < 10; i++) {
                    sender.table("defer_multi_cycle")
                            .longColumn("id", i)
                            .at(1_000_000_000_000L + i * 1000L, ChronoUnit.MICROS);
                }
                sender.flush();

                sender.setDeferCommit(false);
                for (int i = 10; i < 15; i++) {
                    sender.table("defer_multi_cycle")
                            .longColumn("id", i)
                            .at(1_000_000_000_000L + i * 1000L, ChronoUnit.MICROS);
                }
                sender.flush();

                // Cycle 2: defer → commit on the same connection
                sender.setDeferCommit(true);
                for (int i = 15; i < 25; i++) {
                    sender.table("defer_multi_cycle")
                            .longColumn("id", i)
                            .at(1_000_000_000_000L + i * 1000L, ChronoUnit.MICROS);
                }
                sender.flush();

                sender.setDeferCommit(false);
                for (int i = 25; i < 30; i++) {
                    sender.table("defer_multi_cycle")
                            .longColumn("id", i)
                            .at(1_000_000_000_000L + i * 1000L, ChronoUnit.MICROS);
                }
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM defer_multi_cycle")
                    .noLeakCheck()
                    .returnsOnce("count\n30\n");
            assertQuery("SELECT min(id), max(id) FROM defer_multi_cycle")
                    .noLeakCheck()
                    .returnsOnce("min\tmax\n0\t29\n");
        });
    }

    @Test
    public void testDeferredCommitLocalSchemaErrorCancelsOnlyCurrentRow() throws Exception {
        runInContext((port) -> {
            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table("defer_mismatch_a")
                        .doubleColumn("px", 1.5)
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.flush();
            }
            drainWalQueue();

            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.setDeferCommit(true);
                for (int i = 0; i < 10; i++) {
                    sender.table("defer_mismatch_b")
                            .longColumn("id", i)
                            .at(1_000_000_000_000L + i * 1000L, ChronoUnit.MICROS);
                }
                sender.flush();

                sender.table("defer_mismatch_a");
                assertSchemaError(LineSenderSchemaException.Reason.INVALID_VALUE,
                        () -> sender.stringColumn("px", "not-a-double"),
                        "table=defer_mismatch_a", "column=px", "inputType=STRING",
                        "targetType=DOUBLE", "detail=invalid numeric text");
                sender.cancelRow();

                // A local row error never reached the server and therefore cannot roll back
                // the valid deferred rows. The next committing batch publishes them.
                sender.setDeferCommit(false);
                sender.table("defer_mismatch_b")
                        .longColumn("id", 10)
                        .at(1_000_000_000_010L, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();

            assertQuery("SELECT px FROM defer_mismatch_a")
                    .noLeakCheck()
                    .returnsOnce("px\n1.5\n");
            assertQuery("SELECT count(), min(id), max(id) FROM defer_mismatch_b")
                    .noLeakCheck()
                    .expectSize().noRandomAccess().returns("count\tmin\tmax\n11\t0\t10\n");
        });
    }

    @Test
    public void testDeferredCommitSchemaMismatchRollsBack() throws Exception {
        runInContext((port) -> {
            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table("defer_mismatch_off_a")
                        .doubleColumn("px", 1.5)
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.flush();
            }
            drainWalQueue();

            // Under schema_mode=off, the STRING value reaches the server and rolls back deferred rows.
            CompletableFuture<SenderError> errorFut = new CompletableFuture<>();
            try (QwpWebSocketSender sender = connectWs(port, errorFut::complete, 1, Sender.SchemaMode.OFF)) {
                sender.setDeferCommit(true);
                for (int i = 0; i < 10; i++) {
                    sender.table("defer_mismatch_off_b")
                            .longColumn("id", i)
                            .at(1_000_000_000_000L + i * 1000L, ChronoUnit.MICROS);
                }
                sender.flush();

                sender.table("defer_mismatch_off_a")
                        .stringColumn("px", "not-a-double")
                        .at(2_000_000, ChronoUnit.MICROS);
                sender.flush();

                SenderError err = errorFut.get(10, TimeUnit.SECONDS);
                Assert.assertEquals(SenderError.Category.SCHEMA_MISMATCH, err.getCategory());
            }

            drainWalQueue();

            assertQuery("SELECT px FROM defer_mismatch_off_a")
                    .noLeakCheck()
                    .expectSize()
                    .returns("px\n1.5\n");

            try {
                assertQuery("SELECT count() FROM defer_mismatch_off_b")
                        .noLeakCheck()
                        .expectSize().noRandomAccess()
                        .returns("count\n0\n");
            } catch (AssertionError e) {
                if (!e.getMessage().contains("defer_mismatch_off_b")) {
                    throw e;
                }
            }
        });
    }

    @Test
    public void testDeferredCommitSingleDeferredMessage() throws Exception {
        runInContext((port) -> {
            try (QwpWebSocketSender sender = connectWs(port)) {
                // One deferred message
                sender.setDeferCommit(true);
                for (int i = 0; i < 5; i++) {
                    sender.table("defer_single")
                            .longColumn("id", i)
                            .at(1_000_000_000_000L + i * 1000L, ChronoUnit.MICROS);
                }
                sender.flush();

                // Immediately followed by a committing message
                sender.setDeferCommit(false);
                for (int i = 5; i < 10; i++) {
                    sender.table("defer_single")
                            .longColumn("id", i)
                            .at(1_000_000_000_000L + i * 1000L, ChronoUnit.MICROS);
                }
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM defer_single")
                    .noLeakCheck()
                    .returnsOnce("count\n10\n");
        });
    }

    @Test
    public void testDeferredCommitSymbolDictContinuity() throws Exception {
        runInContext((port) -> {
            try (QwpWebSocketSender sender = connectWs(port)) {
                // Deferred message 1: introduce symbols
                sender.setDeferCommit(true);
                sender.table("defer_symbol")
                        .symbol("host", "server-01")
                        .longColumn("val", 1)
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.table("defer_symbol")
                        .symbol("host", "server-02")
                        .longColumn("val", 2)
                        .at(2_000_000, ChronoUnit.MICROS);
                sender.flush();

                // Deferred message 2: reuse "server-01" + add new "server-03"
                sender.table("defer_symbol")
                        .symbol("host", "server-01")
                        .longColumn("val", 3)
                        .at(3_000_000, ChronoUnit.MICROS);
                sender.table("defer_symbol")
                        .symbol("host", "server-03")
                        .longColumn("val", 4)
                        .at(4_000_000, ChronoUnit.MICROS);
                sender.flush();

                // Committing message: reuse symbol from message 1
                sender.setDeferCommit(false);
                sender.table("defer_symbol")
                        .symbol("host", "server-02")
                        .longColumn("val", 5)
                        .at(5_000_000, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT host, val, timestamp FROM defer_symbol ORDER BY timestamp")
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .expectSize()
                    .returns("""
                            host\tval\ttimestamp
                            server-01\t1\t1970-01-01T00:00:01.000000Z
                            server-02\t2\t1970-01-01T00:00:02.000000Z
                            server-01\t3\t1970-01-01T00:00:03.000000Z
                            server-03\t4\t1970-01-01T00:00:04.000000Z
                            server-02\t5\t1970-01-01T00:00:05.000000Z
                            """);
        });
    }

    @Test
    public void testDouble() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_double";

            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(table)
                        .doubleColumn("value", 3.14)
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.table(table)
                        .doubleColumn("value", -2.718)
                        .at(2_000_000, ChronoUnit.MICROS);
                sender.table(table)
                        .doubleColumn("value", 0.0)
                        .at(3_000_000, ChronoUnit.MICROS);
                sender.table(table)
                        .doubleColumn("value", Double.MAX_VALUE)
                        .at(4_000_000, ChronoUnit.MICROS);
                sender.table(table)
                        .doubleColumn("value", Double.MIN_VALUE)
                        .at(5_000_000, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("count\n5\n");
            assertQuery("SELECT value FROM " + table + " ORDER BY timestamp LIMIT 3")
                    .noLeakCheck()
                    .returnsOnce("""
                            value
                            3.14
                            -2.718
                            0.0
                            """);
        });
    }

    @Test
    public void testDoubleArray() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_double_array";

            double[] arr1d = createDoubleArray(5);
            double[][] arr2d = createDoubleArray(2, 3);
            double[][][] arr3d = createDoubleArray(1, 2, 3);

            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(table)
                        .doubleArray("a1", arr1d)
                        .doubleArray("a2", arr2d)
                        .doubleArray("a3", arr3d)
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("count\n1\n");
        });
    }

    @Test
    public void testNamedDesignatedTimestampInAutoSchemaMode() throws Exception {
        runInContext(port -> {
            String microTable = "test_qwp_named_designated_ts_micro";
            execute("CREATE TABLE " + microTable + " (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");

            try (Sender sender = Sender.fromConfig("ws::addr=localhost:" + port + ";")) {
                sender.table(microTable)
                        .longColumn("x", 1L)
                        .timestampColumn("ts", 1_000_000L, ChronoUnit.MICROS)
                        .atNow();
                sender.table(microTable)
                        .longColumn("x", 2L)
                        .timestampColumn("ts", Instant.ofEpochSecond(2))
                        .atNow();
                sender.table(microTable)
                        .longColumn("x", 3L)
                        .longColumn("ts", 3_000_000L)
                        .atNow();
                sender.table(microTable)
                        .longColumn("x", 4L)
                        .stringColumn("TS", "1970-01-01T00:00:04.000000Z")
                        .atNow();
                sender.table(microTable)
                        .longColumn("x", 5L)
                        .at(5_000_000L, ChronoUnit.MICROS);
                // First value wins when both a named designated write and at() appear on the same row.
                sender.table(microTable)
                        .longColumn("x", 6L)
                        .timestampColumn("ts", 6_000_000L, ChronoUnit.MICROS)
                        .at(9_000_000L, ChronoUnit.MICROS);
                sender.table(microTable)
                        .longColumn("x", 7L)
                        .stringColumn("ts", null)
                        .atNow();
                // A NULL named value leaves the designated timestamp to at().
                sender.table(microTable)
                        .longColumn("x", 8L)
                        .stringColumn("ts", null)
                        .at(8_000_000L, ChronoUnit.MICROS);
                sender.table(microTable)
                        .longColumn("x", 9L)
                        .longColumn("ts", Long.MIN_VALUE)
                        .at(Instant.ofEpochSecond(9));
                // at() rejects an invalid argument even after a named value, and the row rolls back.
                sender.table(microTable)
                        .longColumn("x", 10L)
                        .timestampColumn("ts", 10_000_000L, ChronoUnit.MICROS);
                LineSenderSchemaException error = Assert.assertThrows(
                        LineSenderSchemaException.class,
                        () -> sender.at((Instant) null)
                );
                Assert.assertEquals(LineSenderSchemaException.Reason.INVALID_VALUE, error.getReason());
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT x, ts FROM " + microTable + " WHERE x <> 7 ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            x\tts
                            1\t1970-01-01T00:00:01.000000Z
                            2\t1970-01-01T00:00:02.000000Z
                            3\t1970-01-01T00:00:03.000000Z
                            4\t1970-01-01T00:00:04.000000Z
                            5\t1970-01-01T00:00:05.000000Z
                            6\t1970-01-01T00:00:06.000000Z
                            8\t1970-01-01T00:00:08.000000Z
                            9\t1970-01-01T00:00:09.000000Z
                            """);
            assertQuery("SELECT count() FROM " + microTable + " WHERE x = 7 AND ts > '2020-01-01T00:00:00.000000Z'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n1\n");

            String nanoTable = "test_qwp_named_designated_ts_nano";
            execute("CREATE TABLE " + nanoTable + " (x LONG, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY WAL");

            try (Sender sender = Sender.fromConfig("ws::addr=localhost:" + port + ";")) {
                sender.table(nanoTable)
                        .longColumn("x", 1L)
                        .timestampColumn("ts", 1_000_000L, ChronoUnit.MICROS)
                        .atNow();
                sender.table(nanoTable)
                        .longColumn("x", 2L)
                        .timestampColumn("ts", Instant.ofEpochSecond(2, 123_456_789))
                        .atNow();
                sender.table(nanoTable)
                        .longColumn("x", 3L)
                        .longColumn("ts", 3_000_000_000L)
                        .atNow();
                sender.table(nanoTable)
                        .longColumn("x", 4L)
                        .timestampColumn("ts", 4_000_000_000L, ChronoUnit.NANOS)
                        .atNow();
                sender.table(nanoTable)
                        .longColumn("x", 5L)
                        .at(5_000_000_000L, ChronoUnit.NANOS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT x, ts FROM " + nanoTable + " ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            x\tts
                            1\t1970-01-01T00:00:01.000000000Z
                            2\t1970-01-01T00:00:02.123456789Z
                            3\t1970-01-01T00:00:03.000000000Z
                            4\t1970-01-01T00:00:04.000000000Z
                            5\t1970-01-01T00:00:05.000000000Z
                            """);
        });
    }

    @Test
    public void testDuplicateDesignatedTimestampRejectedWhenNamedColumnIsFirst() throws Exception {
        assertDuplicateDesignatedTimestampRejected("test_qwp_duplicate_ts_named_first", false);
    }

    @Test
    public void testDuplicateDesignatedTimestampRejectedWhenUnnamedColumnIsFirst() throws Exception {
        assertDuplicateDesignatedTimestampRejected("test_qwp_duplicate_ts_unnamed_first", true);
    }

    /**
     * Regression: empty BINARY ingested via the Java client must round-trip
     * as an empty (non-null) value, not as NULL.
     * <p>
     * Cairo's {@code MemoryCARW.putBin(long, long)} and {@code
     * MemoryPARWImpl.putBin(long, long)} used to write {@code NULL_LEN} (-1)
     * as the length prefix when {@code len == 0}, conflating empty with null.
     * The QWP-WS WAL ingest path (the only production caller of the {@code
     * (from, len)} overload, via {@code
     * WalColumnarRowAppender.putBinaryColumn}) drove a non-null empty {@code
     * DirectUtf8Sequence} into {@code putBin(ptr, 0)}, so {@code byte[0]}
     * sent through {@code sender.binaryColumn} was silently stored as NULL
     * and read back as NULL by SQL and by the QWP egress reader.
     * <p>
     * After the fix, {@code putBin(from, len)} treats {@code len >= 0} as a
     * real value (callers signal NULL via a negative {@code len} or via
     * {@code putNullBin}). This test pins the corrected semantic
     * end-to-end: a missing column still yields NULL while
     * {@code binaryColumn("b", new byte[0])} yields a length-0 non-null
     * value, distinct from NULL on both the {@code length()} and {@code IS
     * NULL} predicates.
     */
    @Test
    public void testEmptyBinaryColumnRoundTripsAsNonNull() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_empty_binary_round_trip";
            execute("CREATE TABLE " + table
                    + " (b BINARY, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");

            byte[] payload = {0x01, 0x02, 0x03, 0x04};

            try (QwpWebSocketSender sender = connectWs(port)) {
                // Row 1: a small non-null payload. Anchors the "happy path"
                // so a regression that flips every BINARY to NULL trips here
                // as well as on the empty row.
                sender.table(table)
                        .binaryColumn("b", payload)
                        .at(1_000_000, ChronoUnit.MICROS);
                // Row 2: column omitted -> NULL via the row-level null
                // bitmap. The (length=-1, isNull=true) signal must keep
                // working after the fix.
                sender.table(table)
                        .at(2_000_000, ChronoUnit.MICROS);
                // Row 3: empty payload sent explicitly. Before the fix this
                // round-tripped as NULL; after the fix it is a length-0
                // non-null BINARY.
                sender.table(table)
                        .binaryColumn("b", new byte[0])
                        .at(3_000_000, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            // length() distinguishes the three cases on a single line:
            //   4  -> non-null with payload bytes
            //   -1 -> NULL (implicit via omitted column)
            //   0  -> empty non-null (regression target)
            assertQuery("SELECT length(b) AS len FROM " + table + " ORDER BY ts")
                    .noLeakCheck()
                    .returnsOnce("""
                            len
                            4
                            -1
                            0
                            """);
            // IS NULL pins null-vs-empty independently of length(), so a
            // future regression that emits empty as NULL on the wire but
            // keeps the length prefix at 0 (e.g. a server-side change that
            // re-introduces fillNulls for BINARY column-tops) is caught
            // here.
            assertQuery("SELECT b IS NULL AS isnull FROM " + table + " ORDER BY ts")
                    .noLeakCheck()
                    .returnsOnce("""
                            isnull
                            false
                            true
                            false
                            """);
        });
    }

    @Test
    public void testEmptyColumnNameRejected() throws Exception {
        runInContext((port) -> {
            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table("ws_empty_col_name");
                assertSchemaError(LineSenderSchemaException.Reason.INVALID_VALUE,
                        () -> sender.longColumn("", 42),
                        "table=ws_empty_col_name", "inputType=LONG", "detail=invalid column name");
                sender.cancelRow();
            }
        });
    }

    @Test
    public void testEmptyTableNameRejected() throws Exception {
        runInContext((port) -> {
            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table("")
                        .longColumn("value", 42)
                        .at(1_000_000_000_000L, ChronoUnit.MICROS);
                Assert.fail("Expected LineSenderException for empty table name");
            } catch (LineSenderException e) {
                Assert.assertTrue("Error should mention empty table name: " + e.getMessage(),
                        e.getMessage().contains("table name cannot be empty"));
            }
        });
    }

    @Test
    public void testFlushUnderSpellingsOfOneTableCommitsOnce() throws Exception {
        // The client keeps a buffer per spelling of a table name, so one flush carries
        // blocks for "ж_tä", "Ж_TÄ" and "ж_Tä", which the engine resolves to one table.
        // The server folded only ASCII case, kept a writer per non-ASCII spelling, and
        // committed the flush once per writer.
        runInContext((port) -> {
            execute("CREATE TABLE \"ж_tä\" (v LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL");
            final TableToken token = engine.verifyTableName("ж_tä");
            final long txnBefore = engine.getTableSequencerAPI().lastTxn(token);
            final String[] spellings = {"ж_tä", "Ж_TÄ", "ж_Tä"};
            try (QwpWebSocketSender sender = connectWs(port)) {
                for (int i = 0; i < 30; i++) {
                    sender.table(spellings[i % spellings.length])
                            .longColumn("v", i)
                            .at(1_000_000_000_000L + i, ChronoUnit.MICROS);
                }
                sender.flush();
                Assert.assertTrue(sender.drain(60_000));
                Assert.assertEquals("one transaction", txnBefore + 1, engine.getTableSequencerAPI().lastTxn(token));
            }
            drainWalQueue();
            assertQuery("SELECT count(), count_distinct(v), min(v), max(v) FROM \"Ж_tÄ\"").noLeakCheck()
                    .noRandomAccess().expectSize().returns("count\tcount_distinct\tmin\tmax\n30\t30\t0\t29\n");
        });
    }

    @Test
    public void testFloat() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_float";

            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(table)
                        .floatColumn("f", 1.5f)
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.table(table)
                        .floatColumn("f", -2.25f)
                        .at(2_000_000, ChronoUnit.MICROS);
                sender.table(table)
                        .floatColumn("f", 0.0f)
                        .at(3_000_000, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("count\n3\n");
            assertQuery("SELECT f FROM " + table + " ORDER BY timestamp")
                    .noLeakCheck()
                    .returnsOnce("""
                            f
                            1.5
                            -2.25
                            0.0
                            """);
        });
    }

    /**
     * Regression check for the between-batch GEOHASH precision lock. When a
     * column has zero values in a batch (every row leaves it null), the wire
     * encoder must still emit the schema-locked precision varint rather than
     * the writer's {@code precision = 1} fallback -- otherwise the strict
     * server-side check added in {@code 91c0824b0d} rejects the batch as
     * <pre>
     *   GeoHash precision mismatch [column=g, columnType=GEOHASH(4c), wireBits=1]
     * </pre>
     * once the column has been auto-created at a real precision. The fix lives
     * in {@code ColumnBuffer.reset()}, which now preserves
     * {@code geohashPrecision} across batches.
     */
    @Test
    public void testGeoHashColumnPrecisionPersistsAcrossBatches() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_geohash_persists_precision";
            execute("CREATE TABLE " + table + " (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");

            try (QwpWebSocketSender sender = connectWs(port)) {
                // Batch 1: write "g" with 20-bit precision. Server auto-creates
                // GEOHASH(4c).
                sender.table(table)
                        .geoHashColumn("g", "u33d")
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.flush();
                drainWalQueue();

                // Batch 2: no row writes "g". The column persists in the
                // sender's buffer schema (reset() keeps column defs) but its
                // geohashPrecision was reset to -1. The encoder writes
                // precision varint = 1, which the server rejects.
                sender.table(table)
                        .longColumn("other", 1L)
                        .at(2_000_000, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            // Expected once fixed: both rows ingested.
            assertQuery("SELECT count() FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("count\n2\n");
        });
    }

    @Test
    public void testGeoHashColumnValidation() throws Exception {
        // Client-side validation of the public geoHashColumn API: precision out
        // of range, null/empty/too-long/invalid base32 string, and precision
        // mismatch within a single column over multiple rows. None of these
        // should reach the wire; the sender raises LineSenderException before
        // anything is encoded.
        runInContext((port) -> {
            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table("dummy");
                assertThrowsContains(() -> sender.geoHashColumn("g", 0L, 0),
                        "invalid GEOHASH precision");
                sender.cancelRow();

                sender.table("dummy");
                assertThrowsContains(() -> sender.geoHashColumn("g", 0L, 61),
                        "invalid GEOHASH precision");
                sender.cancelRow();

                sender.table("dummy");
                assertThrowsContains(() -> sender.geoHashColumn("g", null),
                        "GEOHASH string cannot be null");
                sender.cancelRow();

                sender.table("dummy");
                assertThrowsContains(() -> sender.geoHashColumn("g", ""),
                        "GEOHASH string cannot be empty");
                sender.cancelRow();

                sender.table("dummy");
                assertThrowsContains(() -> sender.geoHashColumn("g", "0123456789abc"),
                        "GEOHASH string exceeds 12 characters");
                sender.cancelRow();

                sender.table("dummy");
                // 'a' is reserved (not in geohash base32 alphabet); the decoder
                // rejects it as an invalid character.
                assertThrowsContains(() -> sender.geoHashColumn("g", "ua"),
                        "invalid GEOHASH string");
                sender.cancelRow();

                // Precision is locked on first value; a subsequent row at a
                // different precision must throw before reaching the wire.
                sender.table("dummy")
                        .geoHashColumn("g", 0L, 20)
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.table("dummy");
                assertThrowsContains(() -> sender.geoHashColumn("g", 0L, 25),
                        "GEOHASH precision mismatch");
                sender.cancelRow();
            }
        });
    }

    @Test
    public void testGeoHashWirePrecisionMismatchRejected() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_geohash_prec_mismatch";
            execute("CREATE TABLE " + table + " (col GEOHASH(5b), ts TIMESTAMP) " +
                    "TIMESTAMP(ts) PARTITION BY DAY WAL");

            assertServerRejection(port, table,
                    (s, t) -> {
                        QwpTableBuffer buf = s.getTableBuffer(t);
                        QwpTableBuffer.ColumnBuffer col = buf.getOrCreateColumn("col", TYPE_GEOHASH, true);
                        // Wire precision is 35 bits (5-byte values); the column is 5 bits (1-byte storage).
                        // The server must reject this batch instead of silently truncating.
                        col.addGeoHash(0x123456789AL, 35);
                        s.at(1_000_000_000L, ChronoUnit.MICROS);
                    },
                    "GeoHash precision mismatch", "GEOHASH");
        });
    }

    @Test
    public void testInt() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_int";

            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(table)
                        .intColumn("value", Integer.MIN_VALUE + 1)
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.table(table)
                        .intColumn("value", 0)
                        .at(2_000_000, ChronoUnit.MICROS);
                sender.table(table)
                        .intColumn("value", Integer.MAX_VALUE)
                        .at(3_000_000, ChronoUnit.MICROS);
                // Integer.MIN_VALUE is the null sentinel for INT
                sender.table(table)
                        .intColumn("value", Integer.MIN_VALUE)
                        .at(4_000_000, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("count\n4\n");
            assertQuery("SELECT value FROM " + table + " ORDER BY timestamp")
                    .noLeakCheck()
                    .returnsOnce("""
                            value
                            -2147483647
                            0
                            2147483647
                            null
                            """);
        });
    }

    @Test
    public void testIntColumnIntoIPv4TranslatesNullSentinel() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_int_to_ipv4_null";
            // Schema mode converts INT input to target-native IPv4 wire data.
            // Integer.MIN_VALUE is the INT source null sentinel, whereas IPv4
            // stores null as zero. The client must translate the sentinel before
            // append instead of sending the address 128.0.0.0.
            execute("CREATE TABLE " + table + " (addr IPv4, ts TIMESTAMP) "
                    + "TIMESTAMP(ts) PARTITION BY DAY WAL");

            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(table)
                        .intColumn("addr", Integer.MIN_VALUE)   // INT_NULL
                        .at(1_000_000, ChronoUnit.MICROS);
                // Sanity row to confirm the TYPE_INT migration path
                // still ingests real values correctly after the fix.
                sender.table(table)
                        .intColumn("addr", 0x0A000001)          // 10.0.0.1
                        .at(2_000_000, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT coalesce(addr::string, 'null') v FROM " + table + " ORDER BY ts")
                    .noLeakCheck()
                    .returnsOnce("""
                            v
                            null
                            10.0.0.1
                            """);
        });
    }

    @Test
    public void testLiveViewTargetIsRejectedTerminally() throws Exception {
        runInContext((port) -> {
            // A live view is WAL-backed derived state, so QwpTudCache refuses to hand the
            // sender a writer for it. That refusal is permanent: replaying byte-identical
            // frames cannot turn the view into a writable table. It therefore has to reach
            // the client as a terminal SCHEMA_MISMATCH NACK.
            //
            // Classified as a plain non-critical CairoException it mapped to
            // NOT_ACCEPTING_WRITES -> STATUS_WRITE_ERROR -> Policy.RETRIABLE, so the
            // store-and-forward sender reconnect-replayed the doomed frame from the SF log
            // up to max_frame_rejections times, stalling every frame behind it, and then
            // halted anyway - as the poison-frame PROTOCOL_VIOLATION, naming the wrong cause.
            // This test observes the FIRST SenderError, which is what tells the two apart:
            // under the old classification that first strike is a retriable WRITE_ERROR.
            execute("CREATE TABLE lv_base (val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR WAL");
            execute("CREATE LIVE VIEW lv_target FLUSH EVERY 1s START FROM NOW AS "
                    + "SELECT val, ts, count(*) OVER (PARTITION BY val ORDER BY ts "
                    + "ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS rn FROM lv_base");

            assertServerRejection(port, "lv_target",
                    (s, t) -> s.table(t).longColumn("val", 1).at(1_000_000, ChronoUnit.MICROS),
                    "cannot modify live view", "[view=lv_target]");

            // The view must be untouched: no foreign row may reach its WAL.
            drainWalQueue();
            assertQuery("SELECT count() FROM lv_target")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n0\n");
        });
    }

    @Test
    public void testLong() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_long";

            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(table)
                        .longColumn("value", Long.MIN_VALUE + 1)
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.table(table)
                        .longColumn("value", 0L)
                        .at(2_000_000, ChronoUnit.MICROS);
                sender.table(table)
                        .longColumn("value", Long.MAX_VALUE)
                        .at(3_000_000, ChronoUnit.MICROS);
                // Long.MIN_VALUE is the null sentinel for LONG
                sender.table(table)
                        .longColumn("value", Long.MIN_VALUE)
                        .at(4_000_000, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("count\n4\n");
            assertQuery("SELECT value FROM " + table + " ORDER BY timestamp")
                    .noLeakCheck()
                    .returnsOnce("""
                            value
                            -9223372036854775807
                            0
                            9223372036854775807
                            null
                            """);
        });
    }

    @Test
    public void testLong256() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_long256";

            try (QwpWebSocketSender sender = connectWs(port)) {
                // 256-bit value: 4 x 64-bit longs in little-endian order
                sender.table(table)
                        .long256Column("value", 1, 2, 3, 4)
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("count\n1\n");
            assertQuery("SELECT value FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("""
                            value
                            0x04000000000000000300000000000000020000000000000001
                            """);
        });
    }

    @Test
    public void testLongArrayRejected() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_long_arr";
            try (QwpWebSocketSender sender = connectWs(port)) {
                assertSchemaError(LineSenderSchemaException.Reason.UNSUPPORTED_FEATURE,
                        () -> sender.table(table).longArray("arr", new long[]{1L, 2L, 3L}),
                        "table=" + table, "column=arr", "inputType=LONG_ARRAY",
                        "input conversion is not implemented");
            }
        });
    }

    @Test
    public void testMatViewBackfillAfterLimitAddedAndRemovedInOneRunIsTerminal() throws Exception {
        runInContext((port) -> {
            // SET REFRESH LIMIT 1 HOUR and SET REFRESH LIMIT 0 HOUR apply in one WAL apply run: the second removes the
            // limit the first gave, so no limit waits, and a write into the view is refused at the first strike, with
            // the refusal no replay can pass.
            createViewWithoutLimit("TIMESTAMP");
            execute("ALTER MATERIALIZED VIEW v SET REFRESH LIMIT 1 HOUR");
            execute("ALTER MATERIALIZED VIEW v SET REFRESH LIMIT 0 HOUR");
            drainWalQueue();
            final TableToken viewToken = engine.verifyTableName("v");
            Assert.assertFalse(engine.isBackfillableMatView(viewToken));
            Assert.assertFalse(engine.isMatViewBackfillOpening(viewToken));
            assertPermanentViewRefusal(port);
            assertViewRows(UNLIMITED_VIEW_ROWS);
        });
    }

    @Test
    public void testMatViewBackfillCachedHandleWhileLimitReAddedIsRetried() throws Exception {
        runInContext((port) -> {
            // A connection keeps the view it resolved past the backfill gate. Once SET REFRESH LIMIT 0 applied and a new
            // SET REFRESH LIMIT waits in the view's WAL, its rows meet the commit-time check, which refuses them with a
            // status the sender retries: the replay lands once the new limit applied.
            createViewWithoutLimit("TIMESTAMP");
            final TableToken viewToken = engine.verifyTableName("v");
            execute("ALTER MATERIALIZED VIEW v SET REFRESH LIMIT 1 HOUR");
            drainWalAndMatViewQueues();
            final CopyOnWriteArrayList<SenderError> errors = new CopyOnWriteArrayList<>();
            final CompletableFuture<SenderError> firstErrorFut = new CompletableFuture<>();
            try (QwpWebSocketSender sender = connectWs(port, err -> {
                errors.add(err);
                firstErrorFut.complete(err);
            })) {
                sender.table("v").symbol("sym", "a").doubleColumn("price", 5.0).at(parseFloorPartialTimestamp("2024-09-10T07:00"), ChronoUnit.MICROS);
                Assert.assertTrue(sender.awaitAckedFsn(sender.flushAndGetSequence(), 10_000));
                execute("ALTER MATERIALIZED VIEW v SET REFRESH LIMIT 0 HOUR");
                drainWalAndMatViewQueues();
                execute("ALTER MATERIALIZED VIEW v SET REFRESH LIMIT 1 HOUR");
                Assert.assertFalse(engine.isBackfillableMatView(viewToken));

                sender.table("v").symbol("sym", "b").doubleColumn("price", 7.0).at(parseFloorPartialTimestamp("2024-09-10T08:00"), ChronoUnit.MICROS);
                final long fsn = sender.flushAndGetSequence();
                final SenderError refusal = firstErrorFut.get(10, TimeUnit.SECONDS);
                Assert.assertSame(SenderError.Category.WRITE_ERROR, refusal.getCategory());
                Assert.assertSame(SenderError.Policy.RETRIABLE, refusal.getAppliedPolicy());
                Assert.assertEquals(PENDING_LIMIT_MESSAGE, refusal.getServerMessage());
                drainWalAndMatViewQueues();
                Assert.assertTrue(engine.isBackfillableMatView(viewToken));
                Assert.assertTrue("the replay must land", sender.awaitAckedFsn(fsn, 30_000));
            }
            assertRetriablePendingLimitRefusals(errors);
            assertViewRows("""
                    sym\tprice\tts
                    a\t5.0\t2024-09-10T07:00:00.000000Z
                    b\t7.0\t2024-09-10T08:00:00.000000Z
                    a\t1.0\t2024-09-10T09:00:00.000000Z
                    a\t2.0\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testMatViewBackfillForcedRefreshLimitRecordsNothing() throws Exception {
        // With cairo.wal.apply.suspended.write.denied, an ALTER of a hard-suspended view applies through the view's
        // table writer at once, outside the view's WAL: SET REFRESH LIMIT leaves nothing on its way, and once SET
        // REFRESH LIMIT 0 removed the limit, a write into the resumed view is refused at the first strike. The view
        // refuses writes while it is suspended.
        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
        runInContext((port) -> {
            createViewWithoutLimit("TIMESTAMP");
            final TableToken viewToken = engine.verifyTableName("v");
            final MatViewState state = engine.getMatViewStateStore().getViewState(viewToken);
            execute("ALTER MATERIALIZED VIEW v SUSPEND WAL");
            final long viewSeqTxn = seqTxn("v");
            execute("ALTER MATERIALIZED VIEW v SET REFRESH LIMIT 1 HOUR");
            Assert.assertTrue(engine.isBackfillableMatView(viewToken));
            execute("ALTER MATERIALIZED VIEW v SET REFRESH LIMIT 0 HOUR");
            Assert.assertFalse(engine.isBackfillableMatView(viewToken));
            Assert.assertFalse(engine.isMatViewBackfillOpening(viewToken));
            Assert.assertEquals(-1, state.getPendingRefreshLimitSeqTxnForTesting());
            Assert.assertEquals(viewSeqTxn, seqTxn("v"));
            execute("ALTER MATERIALIZED VIEW v RESUME WAL");
            drainWalAndMatViewQueues();
            Assert.assertFalse(engine.isMatViewBackfillOpening(viewToken));
            assertPermanentViewRefusal(port);
            assertViewRows(UNLIMITED_VIEW_ROWS);
        });
    }

    @Test
    public void testMatViewBackfillPendingLimitRetriedUntilPoisoned() throws Exception {
        runInContext((port) -> {
            // The view's WAL does not apply the SET REFRESH LIMIT that waits in it: the sender retries the refused frame
            // up to its bound of consecutive rejections, then halts with the poisoned-frame terminal, which embeds the
            // server's last refusal. Nothing of the frame lands, and a new sender's row lands once the limit applied.
            createViewWithoutLimit("TIMESTAMP");
            execute("ALTER MATERIALIZED VIEW v SET REFRESH LIMIT 1 HOUR");
            final long viewSeqTxn = seqTxn("v");
            final CopyOnWriteArrayList<SenderError> errors = new CopyOnWriteArrayList<>();
            final CompletableFuture<SenderError> terminalFut = new CompletableFuture<>();
            final QwpWebSocketSender sender = connectWs(port, err -> {
                errors.add(err);
                if (err.getAppliedPolicy() == SenderError.Policy.TERMINAL) {
                    terminalFut.complete(err);
                }
            }, 2);
            SenderError.Category expectedTerminalCategory = null;
            try {
                sender.table("v").symbol("sym", "b").doubleColumn("price", 7.0).at(parseFloorPartialTimestamp("2024-09-10T08:00"), ChronoUnit.MICROS);
                try {
                    Assert.assertEquals(0, sender.flushAndGetSequence());
                } catch (LineSenderServerException e) {
                    // the I/O thread latched the terminal before the flush's own error poll ran
                }
                final SenderError terminal;
                try {
                    terminal = terminalFut.get(30, TimeUnit.SECONDS);
                } catch (Exception e) {
                    throw new AssertionError("the retries must end in the poisoned-frame terminal: " + errors, e);
                }
                Assert.assertEquals("two refusals, then the terminal: " + errors, 3, errors.size());
                for (int i = 0; i < 2; i++) {
                    final SenderError refusal = errors.get(i);
                    Assert.assertSame(SenderError.Category.WRITE_ERROR, refusal.getCategory());
                    Assert.assertSame(SenderError.Policy.RETRIABLE, refusal.getAppliedPolicy());
                    Assert.assertEquals(PENDING_LIMIT_MESSAGE, refusal.getServerMessage());
                    Assert.assertEquals(0, refusal.getFromFsn());
                    Assert.assertEquals(0, refusal.getToFsn());
                }
                Assert.assertSame(terminal, errors.get(2));
                Assert.assertSame(SenderError.Category.PROTOCOL_VIOLATION, terminal.getCategory());
                Assert.assertEquals(poisonedFrameMessage(0, 2, PENDING_LIMIT_MESSAGE), terminal.getServerMessage());
                expectedTerminalCategory = SenderError.Category.PROTOCOL_VIOLATION;
            } finally {
                assertRejectionTerminalOnClose(sender, terminalFut, expectedTerminalCategory, PENDING_LIMIT_MESSAGE);
            }
            Assert.assertEquals(viewSeqTxn, seqTxn("v"));

            drainWalAndMatViewQueues();
            try (QwpWebSocketSender next = connectWs(port)) {
                next.table("v").symbol("sym", "b").doubleColumn("price", 7.0).at(parseFloorPartialTimestamp("2024-09-10T08:00"), ChronoUnit.MICROS);
                Assert.assertTrue(next.awaitAckedFsn(next.flushAndGetSequence(), 10_000));
            }
            assertViewRows("""
                    sym\tprice\tts
                    b\t7.0\t2024-09-10T08:00:00.000000Z
                    a\t1.0\t2024-09-10T09:00:00.000000Z
                    a\t2.0\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testMatViewBackfillPendingLimitWithManagedZoneRow() throws Exception {
        runInContext((port) -> {
            // A row at 11:20 waits for the view's SET REFRESH LIMIT, then, once the limit of 1 hour applied over the
            // base max 12:00, for the boundary to move past its bucket: the sender, with its default policy, gets the
            // pending refusal, then the managed-zone refusal, both retried, and its replay lands once a base row at
            // 14:00 and its refresh moved the boundary bucket floor to 13:00.
            createViewWithoutLimit("TIMESTAMP");
            execute("ALTER MATERIALIZED VIEW v SET REFRESH LIMIT 1 HOUR");
            final String managedZoneMessage = "backfill row falls in or past the managed zone of materialized view [view=v, "
                    + "maxRowTs=2024-09-10T11:20:00.000000Z, rowBucket=[2024-09-10T11:00:00.000000Z, 2024-09-10T12:00:00.000000Z), "
                    + "boundaryBucketFloor=2024-09-10T11:00:00.000000Z]; backfill bucket end must be at-or-before the boundary bucket floor";
            final CopyOnWriteArrayList<SenderError> errors = new CopyOnWriteArrayList<>();
            final CompletableFuture<SenderError> firstErrorFut = new CompletableFuture<>();
            final CompletableFuture<SenderError> managedZoneErrorFut = new CompletableFuture<>();
            try (QwpWebSocketSender sender = connectWs(port, err -> {
                errors.add(err);
                firstErrorFut.complete(err);
                if (managedZoneMessage.equals(err.getServerMessage())) {
                    managedZoneErrorFut.complete(err);
                }
            })) {
                sender.table("v").symbol("sym", "b").doubleColumn("price", 9.0).at(parseFloorPartialTimestamp("2024-09-10T11:20"), ChronoUnit.MICROS);
                final long fsn = sender.flushAndGetSequence();
                Assert.assertEquals(PENDING_LIMIT_MESSAGE, firstErrorFut.get(10, TimeUnit.SECONDS).getServerMessage());
                drainWalAndMatViewQueues();
                Assert.assertTrue(engine.isBackfillableMatView(engine.verifyTableName("v")));
                managedZoneErrorFut.get(30, TimeUnit.SECONDS);
                execute("INSERT INTO base_price VALUES ('a', 3.0, '2024-09-10T14:00')");
                drainWalAndMatViewQueues();
                Assert.assertTrue("the replay must land", sender.awaitAckedFsn(fsn, 30_000));
            }
            // the pending refusals, then the managed-zone ones, all retried
            boolean isManagedZoneSeen = false;
            for (int i = 0, n = errors.size(); i < n; i++) {
                final SenderError error = errors.get(i);
                Assert.assertSame("errors: " + errors, SenderError.Category.WRITE_ERROR, error.getCategory());
                Assert.assertSame("errors: " + errors, SenderError.Policy.RETRIABLE, error.getAppliedPolicy());
                if (managedZoneMessage.equals(error.getServerMessage())) {
                    isManagedZoneSeen = true;
                } else {
                    Assert.assertFalse("a pending refusal after a managed-zone one: " + errors, isManagedZoneSeen);
                    Assert.assertEquals(PENDING_LIMIT_MESSAGE, error.getServerMessage());
                }
            }
            Assert.assertTrue(isManagedZoneSeen);
            assertViewRows("""
                    sym\tprice\tts
                    a\t1.0\t2024-09-10T09:00:00.000000Z
                    b\t9.0\t2024-09-10T11:20:00.000000Z
                    a\t2.0\t2024-09-10T12:00:00.000000Z
                    a\t3.0\t2024-09-10T14:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testMatViewBackfillPendingLimitWithOtherTablesFrame() throws Exception {
        runInContext((port) -> {
            // One frame writes a row of table t and a view row while the view's SET REFRESH LIMIT waits in its WAL. The
            // view's gate refuses the frame before any of its tables commits, with a status the sender retries, and the
            // replay after the limit applied stores both rows exactly once.
            createViewWithoutLimit("TIMESTAMP");
            execute("ALTER MATERIALIZED VIEW v SET REFRESH LIMIT 1 HOUR");
            final long tSeqTxn = seqTxn("t");
            final long viewSeqTxn = seqTxn("v");
            final CopyOnWriteArrayList<SenderError> errors = new CopyOnWriteArrayList<>();
            final CompletableFuture<SenderError> firstErrorFut = new CompletableFuture<>();
            try (QwpWebSocketSender sender = connectWs(port, err -> {
                errors.add(err);
                firstErrorFut.complete(err);
            })) {
                sender.table("t").longColumn("x", 1).at(parseFloorPartialTimestamp("2024-09-10T00:00"), ChronoUnit.MICROS);
                sender.table("v").symbol("sym", "b").doubleColumn("price", 7.0).at(parseFloorPartialTimestamp("2024-09-10T08:00"), ChronoUnit.MICROS);
                final long fsn = sender.flushAndGetSequence();
                final SenderError refusal = firstErrorFut.get(10, TimeUnit.SECONDS);
                Assert.assertSame(SenderError.Category.WRITE_ERROR, refusal.getCategory());
                Assert.assertEquals(PENDING_LIMIT_MESSAGE, refusal.getServerMessage());
                Assert.assertEquals(tSeqTxn, seqTxn("t"));
                Assert.assertEquals(viewSeqTxn, seqTxn("v"));
                drainWalAndMatViewQueues();
                Assert.assertTrue("the replay must land", sender.awaitAckedFsn(fsn, 30_000));
            }
            assertRetriablePendingLimitRefusals(errors);
            Assert.assertEquals(tSeqTxn + 1, seqTxn("t"));
            drainWalAndMatViewQueues();
            assertQuery("t").noLeakCheck().timestamp("ts").expectSize().returns("""
                    x\tts
                    1\t2024-09-10T00:00:00.000000Z
                    """);
            assertViewRows("""
                    sym\tprice\tts
                    b\t7.0\t2024-09-10T08:00:00.000000Z
                    a\t1.0\t2024-09-10T09:00:00.000000Z
                    a\t2.0\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testMatViewBackfillWhilePendingRefreshLimitZeroIsTerminal() throws Exception {
        runInContext((port) -> {
            // A SET REFRESH LIMIT 0 that waits in the view's WAL gives the view no limit: a write into the view, whose
            // limit was removed before, is refused at the first strike, with the refusal no replay can pass.
            createViewWithoutLimit("TIMESTAMP");
            final TableToken viewToken = engine.verifyTableName("v");
            execute("ALTER MATERIALIZED VIEW v SET REFRESH LIMIT 1 HOUR");
            drainWalAndMatViewQueues();
            execute("ALTER MATERIALIZED VIEW v SET REFRESH LIMIT 0 HOUR");
            drainWalAndMatViewQueues();
            execute("ALTER MATERIALIZED VIEW v SET REFRESH LIMIT 0 HOUR");
            Assert.assertFalse(engine.isBackfillableMatView(viewToken));
            Assert.assertFalse(engine.isMatViewBackfillOpening(viewToken));
            assertPermanentViewRefusal(port);
            assertViewRows(UNLIMITED_VIEW_ROWS);
        });
    }

    @Test
    public void testMatViewBackfillWhileRefreshLimitPendingLandsOnReplay() throws Exception {
        runInContext((port) -> assertPendingLimitRefusalLandsOnReplay(port, "TIMESTAMP", null));
    }

    @Test
    public void testMatViewBackfillWhileRefreshLimitPendingLandsOnReplayNanos() throws Exception {
        runInContext((port) -> assertPendingLimitRefusalLandsOnReplay(port, "TIMESTAMP_NS", null));
    }

    @Test
    public void testMatViewBackfillWhileRefreshLimitPendingLandsOnReplayStoreAndForward() throws Exception {
        final String sfDir = temp.newFolder("sf-backfill-limit-pending").getAbsolutePath();
        runInContext((port) -> assertPendingLimitRefusalLandsOnReplay(port, "TIMESTAMP", sfDir));
    }

    @Test
    public void testMatViewBackfillWhileRefreshLimitPendingReplayedByNextSlotSender() throws Exception {
        final String sfDir = temp.newFolder("sf-backfill-limit-pending-slot").getAbsolutePath();
        runInContext((port) -> {
            // A store-and-forward sender keeps on disk the frame the server refused while the view's SET REFRESH LIMIT
            // waits in the view's WAL. Closed without waiting, it leaves the frame to the next sender on its slot, which
            // replays it once the limit applied: the row lands once, and no error halts either sender.
            createViewWithoutLimit("TIMESTAMP");
            execute("ALTER MATERIALIZED VIEW v SET REFRESH LIMIT 1 HOUR");
            final long viewSeqTxn = seqTxn("v");
            final CopyOnWriteArrayList<SenderError> errors = new CopyOnWriteArrayList<>();
            final CompletableFuture<SenderError> firstErrorFut = new CompletableFuture<>();
            try (QwpWebSocketSender sender = (QwpWebSocketSender) Sender.builder(Sender.Transport.WEBSOCKET)
                    .address("localhost:" + port)
                    .storeAndForwardDir(sfDir)
                    .senderId("pending_limit")
                    .closeFlushTimeoutMillis(0)
                    .errorHandler(err -> {
                        errors.add(err);
                        firstErrorFut.complete(err);
                    })
                    .build()
            ) {
                sender.table("v").symbol("sym", "b").doubleColumn("price", 7.0).at(parseFloorPartialTimestamp("2024-09-10T08:00"), ChronoUnit.MICROS);
                sender.flush();
                final SenderError refusal = firstErrorFut.get(10, TimeUnit.SECONDS);
                Assert.assertSame(SenderError.Category.WRITE_ERROR, refusal.getCategory());
                Assert.assertSame(SenderError.Policy.RETRIABLE, refusal.getAppliedPolicy());
                Assert.assertEquals(PENDING_LIMIT_MESSAGE, refusal.getServerMessage());
            }
            Assert.assertEquals(viewSeqTxn, seqTxn("v"));
            drainWalAndMatViewQueues();
            Assert.assertTrue(engine.isBackfillableMatView(engine.verifyTableName("v")));
            final long appliedViewSeqTxn = seqTxn("v");
            try (QwpWebSocketSender next = (QwpWebSocketSender) Sender.builder(Sender.Transport.WEBSOCKET)
                    .address("localhost:" + port)
                    .storeAndForwardDir(sfDir)
                    .senderId("pending_limit")
                    .errorHandler(errors::add)
                    .build()
            ) {
                // the slot's unacknowledged frame replays as the sender connects
                TestUtils.assertEventually(() -> Assert.assertEquals(appliedViewSeqTxn + 1, seqTxn("v")));
                Assert.assertNotNull(next);
            }
            assertRetriablePendingLimitRefusals(errors);
            assertViewRows("""
                    sym\tprice\tts
                    b\t7.0\t2024-09-10T08:00:00.000000Z
                    a\t1.0\t2024-09-10T09:00:00.000000Z
                    a\t2.0\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testMatViewBackfillWhileSetTtlPendingIsTerminal() throws Exception {
        runInContext((port) -> {
            // Only SET REFRESH LIMIT to a non-zero limit gives a view the limit it needs to take backfill. Another ALTER
            // that waits in the view's WAL, SET TTL here, leaves a write into the view without a limit refused at the
            // first strike, with the refusal no replay can pass.
            createViewWithoutLimit("TIMESTAMP");
            final TableToken viewToken = engine.verifyTableName("v");
            execute("ALTER MATERIALIZED VIEW v SET TTL 2 MONTHS");
            Assert.assertEquals(-1, engine.getMatViewStateStore().getViewState(viewToken).getPendingRefreshLimitSeqTxnForTesting());
            Assert.assertFalse(engine.isMatViewBackfillOpening(viewToken));
            assertPermanentViewRefusal(port);
        });
    }

    @Test
    public void testMatViewBackfillWithStrictSchemaMode() throws Exception {
        runInContext((port) -> {
            // schema_mode=strict refuses a table it cannot describe, so this backfill needs DESCRIBE to answer views.
            createBackfillableView("TIMESTAMP");
            AtomicReference<SenderError> firstError = new AtomicReference<>();
            try (QwpWebSocketSender sender = connectWs(port, err -> firstError.compareAndSet(null, err), 1, Sender.SchemaMode.STRICT)) {
                sender.table("v").symbol("sym", "a").doubleColumn("price", 7.0)
                        .at(parseFloorPartialTimestamp("2024-09-10T08:00"), ChronoUnit.MICROS);
                Assert.assertTrue(sender.awaitAckedFsn(sender.flushAndGetSequence(), 10_000));
            }
            Assert.assertNull(firstError.get());
            assertViewRows("""
                    sym\tprice\tts
                    a\t7.0\t2024-09-10T08:00:00.000000Z
                    a\t1.0\t2024-09-10T09:00:00.000000Z
                    a\t2.0\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testMatViewBackfillWriteDuringRefreshLimitStatementIsRetried() throws Exception {
        runInContext((port) -> {
            // The view's sequencer holds the SET REFRESH LIMIT before the statement records it in the view's state. A
            // write in that window finds the statement in flight and is refused with a status the sender retries: the
            // replay lands once the ALTER applied.
            createViewWithoutLimit("TIMESTAMP");
            final TableToken viewToken = engine.verifyTableName("v");
            final MatViewState state = engine.getMatViewStateStore().getViewState(viewToken);
            final long limitSeqTxn = seqTxn("v") + 1;
            final CopyOnWriteArrayList<SenderError> errors = new CopyOnWriteArrayList<>();
            final CompletableFuture<SenderError> firstErrorFut = new CompletableFuture<>();
            final AtomicLong rowFsn = new AtomicLong(-1);
            final AtomicReference<Throwable> seamFailure = new AtomicReference<>();
            try (QwpWebSocketSender sender = connectWs(port, err -> {
                errors.add(err);
                firstErrorFut.complete(err);
            })) {
                state.setOnRefreshLimitSequencedForTesting(() -> {
                    try {
                        Assert.assertEquals(limitSeqTxn, seqTxn("v"));
                        Assert.assertEquals(-1, state.getPendingRefreshLimitSeqTxnForTesting());
                        sender.table("v").symbol("sym", "b").doubleColumn("price", 7.0).at(parseFloorPartialTimestamp("2024-09-10T08:00"), ChronoUnit.MICROS);
                        rowFsn.set(sender.flushAndGetSequence());
                        final SenderError refusal = firstErrorFut.get(10, TimeUnit.SECONDS);
                        Assert.assertSame(SenderError.Category.WRITE_ERROR, refusal.getCategory());
                        Assert.assertSame(SenderError.Policy.RETRIABLE, refusal.getAppliedPolicy());
                        Assert.assertEquals(PENDING_LIMIT_MESSAGE, refusal.getServerMessage());
                    } catch (Throwable th) {
                        seamFailure.compareAndSet(null, th);
                    }
                });
                execute("ALTER MATERIALIZED VIEW v SET REFRESH LIMIT 1 HOUR");
                if (seamFailure.get() != null) {
                    throw new AssertionError(seamFailure.get());
                }
                Assert.assertEquals(limitSeqTxn, state.getPendingRefreshLimitSeqTxnForTesting());
                drainWalAndMatViewQueues();
                Assert.assertTrue("the replay must land", sender.awaitAckedFsn(rowFsn.get(), 30_000));
            }
            assertRetriablePendingLimitRefusals(errors);
            assertViewRows("""
                    sym\tprice\tts
                    b\t7.0\t2024-09-10T08:00:00.000000Z
                    a\t1.0\t2024-09-10T09:00:00.000000Z
                    a\t2.0\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testMatViewBackfillAfterAddColumnUsesFeedbackSchema() throws Exception {
        runInContext((port) -> {
            // The ack after ADD COLUMN carries the view's new schema, so the sender refuses an INT overflow for qty
            // locally.
            createBackfillableView("TIMESTAMP");
            try (QwpWebSocketSender sender = connectWs(port)) {
                // The frozen clock keeps the snapshot within the age limit, so only feedback can refresh it.
                sender.setNanoClockForTesting(() -> 0L);
                sender.table("v").symbol("sym", "a").doubleColumn("price", 5.0)
                        .at(parseFloorPartialTimestamp("2024-09-10T06:00"), ChronoUnit.MICROS);
                Assert.assertTrue(sender.awaitAckedFsn(sender.flushAndGetSequence(), 10_000));

                execute("ALTER MATERIALIZED VIEW v ADD COLUMN qty INT");
                drainWalAndMatViewQueues();
                sender.table("v").symbol("sym", "a").doubleColumn("price", 6.0)
                        .at(parseFloorPartialTimestamp("2024-09-10T07:00"), ChronoUnit.MICROS);
                Assert.assertTrue(sender.awaitAckedFsn(sender.flushAndGetSequence(), 10_000));

                LineSenderSchemaException error = Assert.assertThrows(
                        LineSenderSchemaException.class,
                        () -> sender.table("v").symbol("sym", "a").longColumn("qty", 3_000_000_000L)
                );
                Assert.assertEquals(LineSenderSchemaException.Reason.INVALID_VALUE, error.getReason());
                sender.table("v").symbol("sym", "a").doubleColumn("price", 8.0).longColumn("qty", 42)
                        .at(parseFloorPartialTimestamp("2024-09-10T08:00"), ChronoUnit.MICROS);
                Assert.assertTrue(sender.awaitAckedFsn(sender.flushAndGetSequence(), 10_000));
            }
            assertViewRows("""
                    sym\tprice\tts\tqty
                    a\t5.0\t2024-09-10T06:00:00.000000Z\tnull
                    a\t6.0\t2024-09-10T07:00:00.000000Z\tnull
                    a\t8.0\t2024-09-10T08:00:00.000000Z\t42
                    a\t1.0\t2024-09-10T09:00:00.000000Z\tnull
                    a\t2.0\t2024-09-10T12:00:00.000000Z\tnull
                    """);
        });
    }

    @Test
    public void testMatViewBackfillAtNowInTimestampedBlockRefused() throws Exception {
        runInContext((port) -> {
            // One block of a frozen-zone row at a client timestamp and a row without a timestamp, which takes the
            // server's time: the block is refused whole, at the first strike, as a terminal SCHEMA_MISMATCH that names
            // the cause, and neither row lands.
            createBackfillableView("TIMESTAMP");
            final long viewSeqTxn = seqTxn("v");
            assertServerTimestampRefusal(port, s -> {
                s.table("v").symbol("sym", "a").doubleColumn("price", 5.0).at(parseFloorPartialTimestamp("2024-09-10T08:00"), ChronoUnit.MICROS);
                s.table("v").symbol("sym", "a").doubleColumn("price", 6.0).atNow();
            });
            Assert.assertEquals(viewSeqTxn, seqTxn("v"));
            assertViewRows("""
                    sym\tprice\tts
                    a\t1.0\t2024-09-10T09:00:00.000000Z
                    a\t2.0\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testMatViewBackfillAtNowRefused() throws Exception {
        assertMatViewBackfillAtNowRefused("TIMESTAMP", "000000Z");
    }

    @Test
    public void testMatViewBackfillAtNowRefusedNanos() throws Exception {
        assertMatViewBackfillAtNowRefused("TIMESTAMP_NS", "000000000Z");
    }

    @Test
    public void testMatViewBackfillBoundaryRows() throws Exception {
        runInContext((port) -> {
            // The bucket-whole rule on the 1h grid: base max 12:00 and REFRESH LIMIT 1 HOUR put the boundary bucket
            // floor at 11:00. A row at 10:59:59.999999 sits in the bucket that ends at 11:00 and lands; a row at 11:00
            // sits in the bucket that ends at 12:00 and is refused as a write error, which the sender retries.
            createBackfillableView("TIMESTAMP");
            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table("v").symbol("sym", "a").doubleColumn("price", 3.0)
                        .at(parseFloorPartialTimestamp("2024-09-10T10:59:59.999999"), ChronoUnit.MICROS);
                Assert.assertTrue(sender.awaitAckedFsn(sender.flushAndGetSequence(), 10_000));
            }
            assertRetriableRefusal(port, "v",
                    (s, t) -> s.table(t).symbol("sym", "a").doubleColumn("price", 4.0)
                            .at(parseFloorPartialTimestamp("2024-09-10T11:00"), ChronoUnit.MICROS),
                    "backfill row falls in or past the managed zone of materialized view [view=v, maxRowTs=2024-09-10T11:00:00.000000Z, "
                            + "rowBucket=[2024-09-10T11:00:00.000000Z, 2024-09-10T12:00:00.000000Z), boundaryBucketFloor=2024-09-10T11:00:00.000000Z]; "
                            + "backfill bucket end must be at-or-before the boundary bucket floor");
            assertViewRows("""
                    sym\tprice\tts
                    a\t1.0\t2024-09-10T09:00:00.000000Z
                    a\t3.0\t2024-09-10T10:59:59.999999Z
                    a\t2.0\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testMatViewBackfillBoundaryRowsNanos() throws Exception {
        runInContext((port) -> {
            // As testMatViewBackfillBoundaryRows on a nanosecond base and view, from a sender at micros: the server
            // checks the block's timestamps after converting them to the column's nanos.
            createBackfillableView("TIMESTAMP_NS");
            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table("v").symbol("sym", "a").doubleColumn("price", 3.0)
                        .at(parseFloorPartialTimestamp("2024-09-10T10:59:59.999999"), ChronoUnit.MICROS);
                Assert.assertTrue(sender.awaitAckedFsn(sender.flushAndGetSequence(), 10_000));
            }
            assertRetriableRefusal(port, "v",
                    (s, t) -> s.table(t).symbol("sym", "a").doubleColumn("price", 4.0)
                            .at(parseFloorPartialTimestamp("2024-09-10T11:00"), ChronoUnit.MICROS),
                    "backfill row falls in or past the managed zone of materialized view [view=v, maxRowTs=2024-09-10T11:00:00.000000000Z, "
                            + "rowBucket=[2024-09-10T11:00:00.000000000Z, 2024-09-10T12:00:00.000000000Z), boundaryBucketFloor=2024-09-10T11:00:00.000000000Z]; "
                            + "backfill bucket end must be at-or-before the boundary bucket floor");
            assertViewRows("""
                    sym\tprice\tts
                    a\t1.0\t2024-09-10T09:00:00.000000000Z
                    a\t3.0\t2024-09-10T10:59:59.999999000Z
                    a\t2.0\t2024-09-10T12:00:00.000000000Z
                    """);
        });
    }

    @Test
    public void testMatViewBackfillCannotAddColumn() throws Exception {
        runInContext((port) -> {
            // A view with REFRESH LIMIT takes backfill into its frozen zone, but not a column it lacks: its columns
            // change only through ALTER MATERIALIZED VIEW. The refusal repeats under byte-identical replay, so it
            // reaches the client as a terminal SCHEMA_MISMATCH.
            execute("CREATE TABLE mv_base (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO mv_base VALUES ('a', 1.0, '2024-09-10T09:10'), ('a', 2.0, '2024-09-10T12:00')");
            execute("CREATE MATERIALIZED VIEW mv_target AS (SELECT sym, last(price) price, ts FROM mv_base SAMPLE BY 1h)");
            drainWalAndMatViewQueues();
            execute("ALTER MATERIALIZED VIEW mv_target SET REFRESH LIMIT 1 HOUR");
            drainWalAndMatViewQueues();
            Assert.assertTrue(engine.isBackfillableMatView(engine.verifyTableName("mv_target")));

            // a frozen-zone row: base max 12:00, limit 1h -> boundary 11:00
            assertServerRejection(port, "mv_target",
                    (s, t) -> s.table(t)
                            .symbol("sym", "a")
                            .doubleColumn("extra", 42.0)
                            .at(parseFloorPartialTimestamp("2024-09-10T08:00"), ChronoUnit.MICROS),
                    "materialized view has no such column, add it with ALTER MATERIALIZED VIEW ... ADD COLUMN",
                    "[table=mv_target, column=extra]");

            drainWalAndMatViewQueues();
            assertQuery("SELECT \"column\", type FROM table_columns('mv_target')")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            column\ttype
                            sym\tSYMBOL
                            price\tDOUBLE
                            ts\tTIMESTAMP
                            """);
            assertQuery("mv_target")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            sym\tprice\tts
                            a\t1.0\t2024-09-10T09:00:00.000000Z
                            a\t2.0\t2024-09-10T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testMatViewBackfillConvertsTextWithViewSchema() throws Exception {
        runInContext((port) -> {
            // The sender converts text to the view's DOUBLE column and refuses unparseable text locally.
            createBackfillableView("TIMESTAMP");
            try (QwpWebSocketSender sender = connectWs(port)) {
                LineSenderSchemaException error = Assert.assertThrows(
                        LineSenderSchemaException.class,
                        () -> sender.table("v").symbol("sym", "a").stringColumn("price", "not a number")
                );
                Assert.assertEquals(LineSenderSchemaException.Reason.INVALID_VALUE, error.getReason());
                sender.table("v").symbol("sym", "a").stringColumn("price", "7.5")
                        .at(parseFloorPartialTimestamp("2024-09-10T08:00"), ChronoUnit.MICROS);
                Assert.assertTrue(sender.awaitAckedFsn(sender.flushAndGetSequence(), 10_000));
            }
            assertViewRows("""
                    sym\tprice\tts
                    a\t7.5\t2024-09-10T08:00:00.000000Z
                    a\t1.0\t2024-09-10T09:00:00.000000Z
                    a\t2.0\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testMatViewBackfillManagedFrameAfterPlainFrame() throws Exception {
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
        runInContext((port) -> {
            // A plain table's frame, then a frame with a managed-zone view row, sent back to back so they can share a
            // commit batch. The view's frame is refused as a write error that names it, which a sender that takes one
            // strike escalates to the poisoned-frame terminal; the plain table's frame commits once.
            createBackfillableView("TIMESTAMP");
            final long tSeqTxn = seqTxn("t");
            final long viewSeqTxn = seqTxn("v");
            final CopyOnWriteArrayList<SenderError> errors = new CopyOnWriteArrayList<>();
            final CompletableFuture<SenderError> terminalFut = new CompletableFuture<>();
            final QwpWebSocketSender sender = connectWs(port, err -> {
                errors.add(err);
                if (err.getAppliedPolicy() == SenderError.Policy.TERMINAL) {
                    terminalFut.complete(err);
                }
            }, 1);
            SenderError.Category expectedTerminalCategory = null;
            try {
                sender.table("t").longColumn("x", 1).at(parseFloorPartialTimestamp("2024-09-10T00:00"), ChronoUnit.MICROS);
                Assert.assertEquals(0, sender.flushAndGetSequence());
                writeManagedViewRow(sender);
                try {
                    Assert.assertEquals(1, sender.flushAndGetSequence());
                } catch (LineSenderServerException e) {
                    // the I/O thread latched the terminal before the flush's own error poll ran
                }
                final SenderError terminal = terminalFut.get(30, TimeUnit.SECONDS);
                Assert.assertEquals("the refusal, then the terminal: " + errors, 2, errors.size());
                final SenderError refusal = errors.get(0);
                Assert.assertSame(SenderError.Category.WRITE_ERROR, refusal.getCategory());
                Assert.assertSame(SenderError.Policy.RETRIABLE, refusal.getAppliedPolicy());
                Assert.assertEquals(MANAGED_ZONE_MESSAGE, refusal.getServerMessage());
                Assert.assertEquals("the error names the view's frame", 1, refusal.getFromFsn());
                Assert.assertEquals(1, refusal.getToFsn());
                Assert.assertSame(SenderError.Category.PROTOCOL_VIOLATION, terminal.getCategory());
                Assert.assertEquals(poisonedFrameMessage(1, 1, MANAGED_ZONE_MESSAGE), terminal.getServerMessage());
                expectedTerminalCategory = SenderError.Category.PROTOCOL_VIOLATION;
            } finally {
                assertRejectionTerminalOnClose(sender, terminalFut, expectedTerminalCategory, MANAGED_ZONE_MESSAGE);
            }
            Assert.assertEquals(tSeqTxn + 1, seqTxn("t"));
            Assert.assertEquals(viewSeqTxn, seqTxn("v"));
            drainWalAndMatViewQueues();
            assertQuery("SELECT x FROM t").noLeakCheck().expectSize().returns("x\n1\n");
            assertViewRows("""
                    sym\tprice\tts
                    a\t1.0\t2024-09-10T09:00:00.000000Z
                    a\t2.0\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testMatViewBackfillDeferredGroupCapCommitMakesManagedZoneRefusalTerminal() throws Exception {
        // A deferred group where view rows already committed at qwp.max.uncommitted.rows while another table holds
        // back the ack must answer a subsequent managed-zone refusal with a terminal SCHEMA_MISMATCH instead of a
        // retriable WRITE_ERROR: otherwise the client replays from ackedFsn+1 on every retry and stores the same
        // frozen-zone view rows once per attempt.
        qwpMaxUncommittedRows = 100;
        runInContext((port) -> {
            createBackfillableView("TIMESTAMP");
            final long tSeqTxn = seqTxn("t");
            final long viewSeqTxn = seqTxn("v");
            final long baseFrozenTs = parseFloorPartialTimestamp("2024-09-10T01:00");
            final long tTs = parseFloorPartialTimestamp("2024-09-10T00:00");
            final CopyOnWriteArrayList<SenderError> errors = new CopyOnWriteArrayList<>();
            final CompletableFuture<SenderError> terminalFut = new CompletableFuture<>();
            // allow multiple retries so a retriable WRITE_ERROR would replay and duplicate the committed view rows
            final QwpWebSocketSender sender = connectWs(port, err -> {
                errors.add(err);
                if (err.getAppliedPolicy() == SenderError.Policy.TERMINAL) {
                    terminalFut.complete(err);
                }
            }, 5);
            SenderError.Category expectedTerminalCategory = null;
            try {
                sender.setDeferCommit(true);
                for (int i = 0; i < 10; i++) {
                    sender.table("t").longColumn("x", i).at(tTs + i * 1_000_000L, ChronoUnit.MICROS);
                }
                Assert.assertEquals(0, sender.flushAndGetSequence());

                for (int i = 0; i < 150; i++) {
                    sender.table("v").symbol("sym", "b").doubleColumn("price", 10.0 + i)
                            .at(baseFrozenTs + i * 1_000_000L, ChronoUnit.MICROS);
                }
                Assert.assertEquals(1, sender.flushAndGetSequence());

                writeManagedViewRow(sender);
                try {
                    sender.flushAndGetSequence();
                } catch (LineSenderServerException e) {
                    // the I/O thread latched the terminal before the flush's own error poll ran
                }
                final SenderError terminal = terminalFut.get(15, TimeUnit.SECONDS);
                Assert.assertEquals("a single terminal refusal with zero retries: " + errors, 1, errors.size());
                Assert.assertSame(SenderError.Category.SCHEMA_MISMATCH, terminal.getCategory());
                Assert.assertSame(SenderError.Policy.TERMINAL, terminal.getAppliedPolicy());
                Assert.assertEquals(MANAGED_ZONE_MESSAGE, terminal.getServerMessage());
                Assert.assertEquals("nothing of the group is acknowledged", -1, sender.getAckedFsn());
                expectedTerminalCategory = SenderError.Category.SCHEMA_MISMATCH;
            } finally {
                assertRejectionTerminalOnClose(sender, terminalFut, expectedTerminalCategory, MANAGED_ZONE_MESSAGE);
            }
            Assert.assertEquals(tSeqTxn, seqTxn("t"));
            Assert.assertEquals(viewSeqTxn + 1, seqTxn("v"));
            drainWalAndMatViewQueues();
            assertQuery("SELECT count() FROM t").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
            // 2 initial view rows + 150 committed once (no duplicates from retries)
            assertQuery("SELECT count() FROM v").noLeakCheck().noRandomAccess().expectSize().returns("count\n152\n");
        });
    }

    @Test
    public void testMatViewBackfillDeferredGroupAckedCapCommitRemainsRetriable() throws Exception {
        // Once every table of a deferred group has committed at the cap so the cumulative ack covers the cap-committed
        // view rows, a later frame's managed-zone refusal has no unacked view rows behind it and stays a retriable
        // WRITE_ERROR; the client replays only from that later frame and does not duplicate the earlier view rows.
        qwpMaxUncommittedRows = 100;
        runInContext((port) -> {
            createBackfillableView("TIMESTAMP");
            final long baseFrozenTs = parseFloorPartialTimestamp("2024-09-10T01:00");
            final long tTs = parseFloorPartialTimestamp("2024-09-10T00:00");
            final CopyOnWriteArrayList<SenderError> errors = new CopyOnWriteArrayList<>();
            final CompletableFuture<SenderError> terminalFut = new CompletableFuture<>();
            final QwpWebSocketSender sender = connectWs(port, err -> {
                errors.add(err);
                if (err.getAppliedPolicy() == SenderError.Policy.TERMINAL) {
                    terminalFut.complete(err);
                }
            }, 2);
            SenderError.Category expectedTerminalCategory = null;
            try {
                sender.setDeferCommit(true);
                for (int i = 0; i < 10; i++) {
                    sender.table("t").longColumn("x", i).at(tTs + i * 1_000_000L, ChronoUnit.MICROS);
                }
                Assert.assertEquals(0, sender.flushAndGetSequence());

                for (int i = 0; i < 150; i++) {
                    sender.table("v").symbol("sym", "b").doubleColumn("price", 10.0 + i)
                            .at(baseFrozenTs + i * 1_000_000L, ChronoUnit.MICROS);
                }
                Assert.assertEquals(1, sender.flushAndGetSequence());

                // push t past the cap so the whole group is committed and covered by the ack
                for (int i = 10; i < 110; i++) {
                    sender.table("t").longColumn("x", i).at(tTs + i * 1_000_000L, ChronoUnit.MICROS);
                }
                Assert.assertEquals(2, sender.flushAndGetSequence());
                Assert.assertTrue("all deferred frames must be acknowledged once every table committed at cap",
                        sender.awaitAckedFsn(2, 10_000));

                sender.setDeferCommit(false);
                writeManagedViewRow(sender);
                try {
                    sender.flushAndGetSequence();
                } catch (LineSenderServerException e) {
                    // the I/O thread latched the terminal before the flush's own error poll ran
                }
                final SenderError terminal = terminalFut.get(15, TimeUnit.SECONDS);
                Assert.assertEquals("two retriable refusals, then the poisoned-frame terminal: " + errors, 3, errors.size());
                for (int i = 0; i < 2; i++) {
                    Assert.assertSame(SenderError.Category.WRITE_ERROR, errors.get(i).getCategory());
                    Assert.assertSame(SenderError.Policy.RETRIABLE, errors.get(i).getAppliedPolicy());
                    Assert.assertEquals(MANAGED_ZONE_MESSAGE, errors.get(i).getServerMessage());
                    Assert.assertEquals(3, errors.get(i).getFromFsn());
                    Assert.assertEquals(3, errors.get(i).getToFsn());
                }
                Assert.assertSame(SenderError.Category.PROTOCOL_VIOLATION, terminal.getCategory());
                Assert.assertEquals(poisonedFrameMessage(3, 2, MANAGED_ZONE_MESSAGE), terminal.getServerMessage());
                expectedTerminalCategory = SenderError.Category.PROTOCOL_VIOLATION;
            } finally {
                assertRejectionTerminalOnClose(sender, terminalFut, expectedTerminalCategory, MANAGED_ZONE_MESSAGE);
            }
            drainWalAndMatViewQueues();
            assertQuery("SELECT count() FROM t").noLeakCheck().noRandomAccess().expectSize().returns("count\n110\n");
            assertQuery("SELECT count() FROM v").noLeakCheck().noRandomAccess().expectSize().returns("count\n152\n");
        });
    }

    @Test
    public void testMatViewBackfillSingleFrameCapCommitThenManagedZoneRefusalIsTerminal() throws Exception {
        // Even in a non-deferred single frame, if an earlier block committed view rows at qwp.max.uncommitted.rows
        // and a later block of the same frame hits a managed-zone refusal, the refusal must be terminal SCHEMA_MISMATCH
        // so the sender does not replay the frame and duplicate the committed view rows.
        qwpMaxUncommittedRows = 100;
        runInContext((port) -> {
            createBackfillableView("TIMESTAMP");
            execute("CREATE MATERIALIZED VIEW v2 AS (SELECT sym, last(price) price, ts FROM base_price SAMPLE BY 1h)");
            drainWalAndMatViewQueues();
            execute("ALTER MATERIALIZED VIEW v2 SET REFRESH LIMIT 1 HOUR");
            drainWalAndMatViewQueues();
            final long baseFrozenTs = parseFloorPartialTimestamp("2024-09-10T01:00");
            final CopyOnWriteArrayList<SenderError> errors = new CopyOnWriteArrayList<>();
            final CompletableFuture<SenderError> terminalFut = new CompletableFuture<>();
            final QwpWebSocketSender sender = connectWs(port, err -> {
                errors.add(err);
                if (err.getAppliedPolicy() == SenderError.Policy.TERMINAL) {
                    terminalFut.complete(err);
                }
            }, 5);
            final String v2ManagedMsg = MANAGED_ZONE_MESSAGE.replace("view=v,", "view=v2,");
            SenderError.Category expectedTerminalCategory = null;
            try {
                for (int i = 0; i < 150; i++) {
                    sender.table("v").symbol("sym", "b").doubleColumn("price", 10.0 + i)
                            .at(baseFrozenTs + i * 1_000_000L, ChronoUnit.MICROS);
                }
                sender.table("v2").symbol("sym", "a").doubleColumn("price", 95.0)
                        .at(parseFloorPartialTimestamp("2024-09-10T12:45"), ChronoUnit.MICROS);
                try {
                    sender.flushAndGetSequence();
                } catch (LineSenderServerException e) {
                    // the I/O thread latched the terminal before the flush's own error poll ran
                }
                final SenderError terminal = terminalFut.get(15, TimeUnit.SECONDS);
                Assert.assertEquals("a single terminal refusal with zero retries: " + errors, 1, errors.size());
                Assert.assertSame(SenderError.Category.SCHEMA_MISMATCH, terminal.getCategory());
                Assert.assertSame(SenderError.Policy.TERMINAL, terminal.getAppliedPolicy());
                Assert.assertEquals(v2ManagedMsg, terminal.getServerMessage());
                expectedTerminalCategory = SenderError.Category.SCHEMA_MISMATCH;
            } finally {
                assertRejectionTerminalOnClose(sender, terminalFut, expectedTerminalCategory, v2ManagedMsg);
            }
            drainWalAndMatViewQueues();
            assertQuery("SELECT count() FROM v").noLeakCheck().noRandomAccess().expectSize().returns("count\n152\n");
            assertQuery("SELECT count() FROM v2").noLeakCheck().noRandomAccess().expectSize().returns("count\n2\n");
        });
    }

    @Test
    public void testMatViewBackfillCommitAllPartialMatViewCommitMakesManagedZoneRefusalTerminal() throws Exception {
        // On a group-closing commit (commitAll), if an earlier view committed and a later view fails at commit time
        // with a managed-zone refusal, the refusal must be terminal SCHEMA_MISMATCH so the sender does not replay
        // the group and duplicate the earlier view's committed rows.
        runInContext((port) -> {
            createBackfillableView("TIMESTAMP");
            execute("CREATE MATERIALIZED VIEW v2 AS (SELECT sym, last(price) price, ts FROM base_price SAMPLE BY 1h)");
            drainWalAndMatViewQueues();
            execute("ALTER MATERIALIZED VIEW v2 SET REFRESH LIMIT 1 HOUR");
            drainWalAndMatViewQueues();
            final TableToken v2Token = engine.verifyTableName("v2");
            final AtomicInteger v2Checks = new AtomicInteger();
            final MatViewBackfillValidator v2Validator = new MatViewBackfillValidator(engine, v2Token);
            // Refuse v2 on its commit check (2nd check, after the early block check passes)
            try (WalWriter v2Writer = engine.getWalWriter(v2Token)) {
                v2Writer.setPreCommitValidator((txnType, dedupMode, txnMinTs, txnMaxTs) -> {
                    if (txnType == WalTxnType.DATA && dedupMode == WalUtils.WAL_DEDUP_MODE_DEFAULT
                            && v2Checks.incrementAndGet() == 2) {
                        throw CairoException.managedZoneRefusal().put("frozen zone moved [view=v2]");
                    }
                    v2Validator.validate(txnType, dedupMode, txnMinTs, txnMaxTs);
                });
            }
            final long baseFrozenTs = parseFloorPartialTimestamp("2024-09-10T01:00");
            final CopyOnWriteArrayList<SenderError> errors = new CopyOnWriteArrayList<>();
            final CompletableFuture<SenderError> terminalFut = new CompletableFuture<>();
            final QwpWebSocketSender sender = connectWs(port, err -> {
                errors.add(err);
                if (err.getAppliedPolicy() == SenderError.Policy.TERMINAL) {
                    terminalFut.complete(err);
                }
            }, 5);
            SenderError.Category expectedTerminalCategory = null;
            try {
                sender.setDeferCommit(true);
                for (int i = 0; i < 10; i++) {
                    sender.table("v").symbol("sym", "b").doubleColumn("price", 10.0 + i)
                            .at(baseFrozenTs + i * 1_000_000L, ChronoUnit.MICROS);
                }
                Assert.assertEquals(0, sender.flushAndGetSequence());

                sender.setDeferCommit(false);
                sender.table("v2").symbol("sym", "c").doubleColumn("price", 20.0)
                        .at(baseFrozenTs, ChronoUnit.MICROS);
                try {
                    sender.flushAndGetSequence();
                } catch (LineSenderServerException e) {
                    // the I/O thread latched the terminal before the flush's own error poll ran
                }
                final SenderError terminal = terminalFut.get(15, TimeUnit.SECONDS);
                Assert.assertEquals("a single terminal refusal with zero retries: " + errors, 1, errors.size());
                Assert.assertSame(SenderError.Category.SCHEMA_MISMATCH, terminal.getCategory());
                Assert.assertSame(SenderError.Policy.TERMINAL, terminal.getAppliedPolicy());
                Assert.assertEquals("frozen zone moved [view=v2]", terminal.getServerMessage());
                expectedTerminalCategory = SenderError.Category.SCHEMA_MISMATCH;
            } finally {
                assertRejectionTerminalOnClose(sender, terminalFut, expectedTerminalCategory, "frozen zone moved [view=v2]");
                try (WalWriter v2Writer = engine.getWalWriter(v2Token)) {
                    v2Writer.setPreCommitValidator(new MatViewBackfillValidator(engine, v2Token));
                }
            }
            drainWalAndMatViewQueues();
            assertQuery("SELECT count() FROM v").noLeakCheck().noRandomAccess().expectSize().returns("count\n12\n");
            assertQuery("SELECT count() FROM v2").noLeakCheck().noRandomAccess().expectSize().returns("count\n2\n");
        });
    }

    @Test
    public void testMatViewBackfillManagedZoneRowRefusedInDeferredGroup() throws Exception {
        runInContext((port) -> {
            // A deferred group commits whole or not at all. A managed-zone view row in a later frame of the group is
            // refused as that frame appends, as a write error, and the group's earlier rows roll back with it. A sender
            // that takes one strike escalates the refusal to the poisoned-frame terminal.
            createBackfillableView("TIMESTAMP");
            final long tSeqTxn = seqTxn("t");
            final long viewSeqTxn = seqTxn("v");
            final CopyOnWriteArrayList<SenderError> errors = new CopyOnWriteArrayList<>();
            final CompletableFuture<SenderError> terminalFut = new CompletableFuture<>();
            final QwpWebSocketSender sender = connectWs(port, err -> {
                errors.add(err);
                if (err.getAppliedPolicy() == SenderError.Policy.TERMINAL) {
                    terminalFut.complete(err);
                }
            }, 1);
            SenderError.Category expectedTerminalCategory = null;
            try {
                sender.setDeferCommit(true);
                sender.table("t").longColumn("x", 1).at(parseFloorPartialTimestamp("2024-09-10T00:00"), ChronoUnit.MICROS);
                Assert.assertEquals(0, sender.flushAndGetSequence());
                writeManagedViewRow(sender);
                try {
                    Assert.assertEquals(1, sender.flushAndGetSequence());
                } catch (LineSenderServerException e) {
                    // the I/O thread latched the terminal before the flush's own error poll ran
                }
                final SenderError terminal;
                try {
                    terminal = terminalFut.get(10, TimeUnit.SECONDS);
                } catch (Exception e) {
                    throw new AssertionError("the deferred frame with the managed-zone row must be refused as it appends", e);
                }
                Assert.assertEquals("the refusal, then the terminal: " + errors, 2, errors.size());
                final SenderError refusal = errors.get(0);
                Assert.assertSame(SenderError.Category.WRITE_ERROR, refusal.getCategory());
                Assert.assertSame(SenderError.Policy.RETRIABLE, refusal.getAppliedPolicy());
                Assert.assertEquals(MANAGED_ZONE_MESSAGE, refusal.getServerMessage());
                Assert.assertTrue("error fsn span [" + refusal.getFromFsn() + ',' + refusal.getToFsn() + "] should cover the view's frame",
                        refusal.getFromFsn() <= 1 && refusal.getToFsn() >= 1);
                Assert.assertSame(SenderError.Category.PROTOCOL_VIOLATION, terminal.getCategory());
                Assert.assertEquals(poisonedFrameMessage(refusal.getFromFsn(), 1, MANAGED_ZONE_MESSAGE), terminal.getServerMessage());
                Assert.assertEquals("nothing of the group is acknowledged", -1, sender.getAckedFsn());
                expectedTerminalCategory = SenderError.Category.PROTOCOL_VIOLATION;
            } finally {
                assertRejectionTerminalOnClose(sender, terminalFut, expectedTerminalCategory, MANAGED_ZONE_MESSAGE);
            }
            Assert.assertEquals(tSeqTxn, seqTxn("t"));
            Assert.assertEquals(viewSeqTxn, seqTxn("v"));
            drainWalAndMatViewQueues();
            assertQuery("SELECT count() FROM t").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
            assertViewRows("""
                    sym\tprice\tts
                    a\t1.0\t2024-09-10T09:00:00.000000Z
                    a\t2.0\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testMatViewBackfillManagedZoneRowRefusedWithOtherTablesAdaptive() throws Exception {
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "adaptive");
        assertManagedZoneRowRefusedWithOtherTables(false);
    }

    @Test
    public void testMatViewBackfillManagedZoneRowRefusedWithOtherTablesNosync() throws Exception {
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
        assertManagedZoneRowRefusedWithOtherTables(false);
    }

    @Test
    public void testMatViewBackfillManagedZoneRowRefusedWithOtherTablesSync() throws Exception {
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        assertManagedZoneRowRefusedWithOtherTables(false);
    }

    @Test
    public void testMatViewBackfillManagedZoneRowRefusedWithOtherTablesViewFirst() throws Exception {
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
        assertManagedZoneRowRefusedWithOtherTables(true);
    }

    @Test
    public void testMatViewBackfillManagedZoneRowRetriedThenPoisoned() throws Exception {
        runInContext((port) -> {
            // A managed-zone row over a base that does not move is refused at every replay: the sender retries it up to
            // its bound of consecutive rejections, then halts with the poisoned-frame terminal, which embeds the
            // server's last refusal. Nothing of the frame lands, and a new sender's frozen-zone row does.
            createBackfillableView("TIMESTAMP");
            final long viewSeqTxn = seqTxn("v");
            final CopyOnWriteArrayList<SenderError> errors = new CopyOnWriteArrayList<>();
            final CompletableFuture<SenderError> terminalFut = new CompletableFuture<>();
            final QwpWebSocketSender sender = connectWs(port, err -> {
                errors.add(err);
                if (err.getAppliedPolicy() == SenderError.Policy.TERMINAL) {
                    terminalFut.complete(err);
                }
            }, 3);
            SenderError.Category expectedTerminalCategory = null;
            try {
                writeManagedViewRow(sender);
                try {
                    Assert.assertEquals(0, sender.flushAndGetSequence());
                } catch (LineSenderServerException e) {
                    // the I/O thread latched the terminal before the flush's own error poll ran
                }
                final SenderError terminal;
                try {
                    terminal = terminalFut.get(30, TimeUnit.SECONDS);
                } catch (Exception e) {
                    throw new AssertionError("the retries must end in the poisoned-frame terminal: " + errors, e);
                }
                Assert.assertEquals("three refusals, then the terminal: " + errors, 4, errors.size());
                for (int i = 0; i < 3; i++) {
                    final SenderError refusal = errors.get(i);
                    Assert.assertSame(SenderError.Category.WRITE_ERROR, refusal.getCategory());
                    Assert.assertSame(SenderError.Policy.RETRIABLE, refusal.getAppliedPolicy());
                    Assert.assertEquals(MANAGED_ZONE_MESSAGE, refusal.getServerMessage());
                    Assert.assertEquals(0, refusal.getFromFsn());
                    Assert.assertEquals(0, refusal.getToFsn());
                }
                Assert.assertSame(terminal, errors.get(3));
                Assert.assertSame(SenderError.Category.PROTOCOL_VIOLATION, terminal.getCategory());
                Assert.assertEquals(poisonedFrameMessage(0, 3, MANAGED_ZONE_MESSAGE), terminal.getServerMessage());
                expectedTerminalCategory = SenderError.Category.PROTOCOL_VIOLATION;
            } finally {
                assertRejectionTerminalOnClose(sender, terminalFut, expectedTerminalCategory, MANAGED_ZONE_MESSAGE);
            }
            Assert.assertEquals(viewSeqTxn, seqTxn("v"));

            try (QwpWebSocketSender next = connectWs(port)) {
                next.table("v").symbol("sym", "a").doubleColumn("price", 7.0).at(parseFloorPartialTimestamp("2024-09-10T08:00"), ChronoUnit.MICROS);
                Assert.assertTrue(next.awaitAckedFsn(next.flushAndGetSequence(), 10_000));
            }
            Assert.assertEquals(viewSeqTxn + 1, seqTxn("v"));
            assertViewRows("""
                    sym\tprice\tts
                    a\t7.0\t2024-09-10T08:00:00.000000Z
                    a\t1.0\t2024-09-10T09:00:00.000000Z
                    a\t2.0\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testMatViewBackfillOutOfRangeTimestampKeepsItsRefusal() throws Exception {
        runInContext((port) -> {
            // A view row whose designated timestamp the column cannot hold gets the per-value refusal it gets on any
            // table, not the frozen-zone refusal: the frozen zone is checked only once every value of the block is.
            createBackfillableView("TIMESTAMP");
            assertServerRejection(port, "v",
                    (s, t) -> s.table(t).symbol("sym", "a").doubleColumn("price", 4.0).at(Micros.YEAR_10000, ChronoUnit.MICROS),
                    "designated timestamp beyond 9999-12-31 is not allowed", "column=ts, value=253402300800000000");
            assertServerRejection(port, "v",
                    (s, t) -> s.table(t).symbol("sym", "a").doubleColumn("price", 4.0).at(-1L, ChronoUnit.MICROS),
                    "designated timestamp before 1970-01-01 is not allowed", "column=ts, value=-1");
            assertViewRows("""
                    sym\tprice\tts
                    a\t1.0\t2024-09-10T09:00:00.000000Z
                    a\t2.0\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testMatViewBackfillRefusalLiftedByRefreshLandsOnReplay() throws Exception {
        runInContext((port) -> assertRefusalLiftedByRefreshLandsOnReplay(port, null));
    }

    @Test
    public void testMatViewBackfillRefusalLiftedByRefreshLandsOnReplayStoreAndForward() throws Exception {
        final String sfDir = temp.newFolder("sf-backfill-refusal-lifted").getAbsolutePath();
        runInContext((port) -> assertRefusalLiftedByRefreshLandsOnReplay(port, sfDir));
    }

    @Test
    public void testMatViewBackfillRefusedByRunningRefreshLandsOnReplay() throws Exception {
        runInContext((port) -> {
            // The first refresh after SET REFRESH LIMIT publishes its running floor from its base snapshot. A base row
            // applied while it runs moves the view's own floor above it, but the check takes the lower floor until the
            // refresh ends, and the floor it commits until the next refresh: a backfill row between the two floors is
            // refused meanwhile. The sender, with its default policy, retries, and its replay lands once the refresh of
            // the newer base row committed the higher floor. The refresh job's seam holds the first refresh with its
            // floor published while the test sends the row.
            execute("CREATE TABLE base_price (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base_price VALUES ('a', 1.0, '2024-09-10T09:10'), ('a', 2.0, '2024-09-10T12:00')");
            execute("CREATE MATERIALIZED VIEW v AS (SELECT sym, last(price) price, ts FROM base_price SAMPLE BY 1h)");
            drainWalAndMatViewQueues();
            execute("ALTER MATERIALIZED VIEW v SET REFRESH LIMIT 1 HOUR");
            drainWalAndMatViewQueues();
            Assert.assertTrue(engine.isBackfillableMatView(engine.verifyTableName("v")));
            // base max 12:30 queues the first refresh under the limit, whose floor is 11:00
            execute("INSERT INTO base_price VALUES ('a', 3.0, '2024-09-10T12:30')");
            drainWalQueue();
            final MatViewState state = engine.getMatViewStateStore().getViewState(engine.verifyTableName("v"));
            final String refusal = "backfill row falls in or past the managed zone of materialized view [view=v, "
                    + "maxRowTs=2024-09-10T11:20:00.000000Z, rowBucket=[2024-09-10T11:00:00.000000Z, 2024-09-10T12:00:00.000000Z), "
                    + "boundaryBucketFloor=2024-09-10T11:00:00.000000Z]; backfill bucket end must be at-or-before the boundary bucket floor";
            final CopyOnWriteArrayList<SenderError> errors = new CopyOnWriteArrayList<>();
            final CompletableFuture<SenderError> firstErrorFut = new CompletableFuture<>();
            final AtomicInteger publications = new AtomicInteger();
            final AtomicLong rowFsn = new AtomicLong(-1);
            final AtomicReference<Throwable> seamFailure = new AtomicReference<>();
            try (QwpWebSocketSender sender = connectWs(port, err -> {
                errors.add(err);
                firstErrorFut.complete(err);
            })) {
                try (MatViewRefreshJob job = createMatViewRefreshJob()) {
                    job.setOnRunningRefreshFloorPublishedForTesting(() -> {
                        if (publications.getAndIncrement() > 0) {
                            return;
                        }
                        try {
                            Assert.assertEquals(parseFloorPartialTimestamp("2024-09-10T11:00"), state.getRunningRefreshFrozenBoundaryFloor());
                            // base max 14:30 puts the view's own floor at 13:00, above the running floor
                            execute("INSERT INTO base_price VALUES ('a', 4.0, '2024-09-10T14:30')");
                            try (ApplyWal2TableJob walApplyJob = createWalApplyJob()) {
                                walApplyJob.applyWalDirect(engine.verifyTableName("base_price"), Job.RUNNING_STATUS);
                            }
                            sender.table("v").symbol("sym", "b").doubleColumn("price", 9.0)
                                    .at(parseFloorPartialTimestamp("2024-09-10T11:20"), ChronoUnit.MICROS);
                            rowFsn.set(sender.flushAndGetSequence());
                            final SenderError error = firstErrorFut.get(10, TimeUnit.SECONDS);
                            Assert.assertSame(SenderError.Category.WRITE_ERROR, error.getCategory());
                            Assert.assertSame(SenderError.Policy.RETRIABLE, error.getAppliedPolicy());
                            Assert.assertEquals(refusal, error.getServerMessage());
                        } catch (Throwable th) {
                            seamFailure.compareAndSet(null, th);
                        }
                    });
                    drainMatViewQueue(job);
                }
                if (seamFailure.get() != null) {
                    throw new AssertionError(seamFailure.get());
                }
                // the first refresh, then the one of the 14:30 row
                Assert.assertEquals(2, publications.get());
                Assert.assertTrue("the replay must land", sender.awaitAckedFsn(rowFsn.get(), 30_000));
            }
            Assert.assertFalse(errors.isEmpty());
            for (int i = 0, n = errors.size(); i < n; i++) {
                final SenderError error = errors.get(i);
                Assert.assertSame("errors: " + errors, SenderError.Policy.RETRIABLE, error.getAppliedPolicy());
                Assert.assertEquals(refusal, error.getServerMessage());
            }
            assertViewRows("""
                    sym\tprice\tts
                    a\t1.0\t2024-09-10T09:00:00.000000Z
                    b\t9.0\t2024-09-10T11:20:00.000000Z
                    a\t3.0\t2024-09-10T12:00:00.000000Z
                    a\t4.0\t2024-09-10T14:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testMatViewBackfillRejectedAfterRefreshLimitRemoved() throws Exception {
        runInContext((port) -> {
            // A connection keeps the table it resolved, past the backfill gate, for as long as it stays open. Rows it
            // sends after ALTER MATERIALIZED VIEW ... SET REFRESH LIMIT 0 are refused with the gate's message, and none
            // lands. The refusal repeats under byte-identical replay, so it reaches the client as a terminal
            // SCHEMA_MISMATCH at the first strike.
            execute("CREATE TABLE mv_base (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO mv_base VALUES ('a', 1.0, '2024-09-10T09:10'), ('a', 2.0, '2024-09-10T12:00')");
            execute("CREATE MATERIALIZED VIEW mv_target AS (SELECT sym, last(price) price, ts FROM mv_base SAMPLE BY 1h)");
            drainWalAndMatViewQueues();
            execute("ALTER MATERIALIZED VIEW mv_target SET REFRESH LIMIT 1 HOUR");
            drainWalAndMatViewQueues();
            Assert.assertTrue(engine.isBackfillableMatView(engine.verifyTableName("mv_target")));

            final CompletableFuture<SenderError> errorFut = new CompletableFuture<>();
            final QwpWebSocketSender sender = connectWs(port, errorFut::complete, 1);
            try {
                // a frozen-zone row: base max 12:00, limit 1h -> boundary 11:00
                sender.table("mv_target")
                        .symbol("sym", "a")
                        .doubleColumn("price", 5.0)
                        .at(parseFloorPartialTimestamp("2024-09-10T08:00"), ChronoUnit.MICROS);
                Assert.assertTrue(sender.awaitAckedFsn(sender.flushAndGetSequence(), 10_000));
                drainWalAndMatViewQueues();
                execute("ALTER MATERIALIZED VIEW mv_target SET REFRESH LIMIT 0 HOUR");
                drainWalAndMatViewQueues();
                Assert.assertFalse(engine.isBackfillableMatView(engine.verifyTableName("mv_target")));

                sender.table("mv_target")
                        .symbol("sym", "a")
                        .doubleColumn("price", 99.0)
                        .at(parseFloorPartialTimestamp("2024-09-10T12:00"), ChronoUnit.MICROS);
                try {
                    sender.flush();
                } catch (LineSenderServerException e) {
                    // the I/O thread latched the refusal before flush()'s own error poll ran
                }
                final SenderError error;
                try {
                    error = errorFut.get(10, TimeUnit.SECONDS);
                } catch (Exception e) {
                    throw new AssertionError("the stale connection's commit must be refused", e);
                }
                final String message = error.getServerMessage();
                Assert.assertTrue(
                        "expected the gate's message, got: " + message,
                        message != null && message.contains("cannot modify materialized view [view=mv_target]")
                );
                Assert.assertSame(SenderError.Category.SCHEMA_MISMATCH, error.getCategory());
                Assert.assertSame(SenderError.Policy.TERMINAL, error.getAppliedPolicy());
            } finally {
                // the refusal may latch a terminal error, which close() reports
                assertRejectionTerminalOnClose(sender, new CompletableFuture<>(), null);
            }

            drainWalAndMatViewQueues();
            assertQuery("mv_target")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            sym\tprice\tts
                            a\t5.0\t2024-09-10T08:00:00.000000Z
                            a\t1.0\t2024-09-10T09:00:00.000000Z
                            a\t2.0\t2024-09-10T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testMatViewBackfillRetryEndsAtPermanentRefusalAfterLimitRemoved() throws Exception {
        runInContext((port) -> {
            // The sender retries a refused managed-zone row, and the retry meets what holds by then: once ALTER
            // MATERIALIZED VIEW ... SET REFRESH LIMIT 0 applied, the view takes no backfill until a DDL gives it a limit
            // again, so the replay is refused as a terminal SCHEMA_MISMATCH, and nothing of the frame lands. The sender
            // holds each replay for 2 seconds, far longer than the ALTER takes to apply; a replay that came first would
            // get the retriable refusal again.
            createBackfillableView("TIMESTAMP");
            final CopyOnWriteArrayList<SenderError> errors = new CopyOnWriteArrayList<>();
            final CompletableFuture<SenderError> firstErrorFut = new CompletableFuture<>();
            final CompletableFuture<SenderError> terminalFut = new CompletableFuture<>();
            final QwpWebSocketSender sender = (QwpWebSocketSender) Sender.builder(Sender.Transport.WEBSOCKET)
                    .address("localhost:" + port)
                    .errorHandler(err -> {
                        errors.add(err);
                        firstErrorFut.complete(err);
                        if (err.getAppliedPolicy() == SenderError.Policy.TERMINAL) {
                            terminalFut.complete(err);
                        }
                    })
                    .reconnectInitialBackoffMillis(2_000)
                    .maxFrameRejections(1_000)
                    .build();
            SenderError.Category expectedTerminalCategory = null;
            try {
                writeManagedViewRow(sender);
                try {
                    Assert.assertEquals(0, sender.flushAndGetSequence());
                } catch (LineSenderServerException e) {
                    // the I/O thread latched an error before the flush's own error poll ran
                }
                final SenderError refusal = firstErrorFut.get(10, TimeUnit.SECONDS);
                Assert.assertSame(SenderError.Category.WRITE_ERROR, refusal.getCategory());
                Assert.assertSame(SenderError.Policy.RETRIABLE, refusal.getAppliedPolicy());
                Assert.assertEquals(MANAGED_ZONE_MESSAGE, refusal.getServerMessage());

                execute("ALTER MATERIALIZED VIEW v SET REFRESH LIMIT 0 HOUR");
                drainWalAndMatViewQueues();
                Assert.assertFalse(engine.isBackfillableMatView(engine.verifyTableName("v")));

                final SenderError terminal;
                try {
                    terminal = terminalFut.get(30, TimeUnit.SECONDS);
                } catch (Exception e) {
                    throw new AssertionError("the replay must be refused without the limit: " + errors, e);
                }
                Assert.assertSame(SenderError.Category.SCHEMA_MISMATCH, terminal.getCategory());
                Assert.assertEquals("cannot modify materialized view [view=v]", terminal.getServerMessage());
                Assert.assertEquals(0, terminal.getFromFsn());
                final int lastIndex = errors.size() - 1;
                Assert.assertSame("the terminal comes last: " + errors, terminal, errors.get(lastIndex));
                for (int i = 0; i < lastIndex; i++) {
                    final SenderError error = errors.get(i);
                    Assert.assertSame(SenderError.Category.WRITE_ERROR, error.getCategory());
                    Assert.assertSame(SenderError.Policy.RETRIABLE, error.getAppliedPolicy());
                    Assert.assertEquals(MANAGED_ZONE_MESSAGE, error.getServerMessage());
                }
                expectedTerminalCategory = SenderError.Category.SCHEMA_MISMATCH;
            } finally {
                assertRejectionTerminalOnClose(sender, terminalFut, expectedTerminalCategory, "cannot modify materialized view [view=v]");
            }
            assertViewRows("""
                    sym\tprice\tts
                    a\t1.0\t2024-09-10T09:00:00.000000Z
                    a\t2.0\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testMatViewBackfillStraddlingBlockRefusedWhole() throws Exception {
        runInContext((port) -> {
            // One block of three view rows, two in the frozen zone and the last in the managed zone: the block is
            // refused whole, as a write error the sender retries, and none of its rows lands.
            createBackfillableView("TIMESTAMP");
            assertRetriableRefusal(port, "v",
                    (s, t) -> {
                        s.table(t).symbol("sym", "a").doubleColumn("price", 5.0).at(parseFloorPartialTimestamp("2024-09-10T09:00"), ChronoUnit.MICROS);
                        s.table(t).symbol("sym", "a").doubleColumn("price", 6.0).at(parseFloorPartialTimestamp("2024-09-10T10:00"), ChronoUnit.MICROS);
                        s.table(t).symbol("sym", "a").doubleColumn("price", 7.0).at(parseFloorPartialTimestamp("2024-09-10T12:00"), ChronoUnit.MICROS);
                    },
                    "backfill row falls in or past the managed zone of materialized view [view=v, maxRowTs=2024-09-10T12:00:00.000000Z, "
                            + "rowBucket=[2024-09-10T12:00:00.000000Z, 2024-09-10T13:00:00.000000Z), boundaryBucketFloor=2024-09-10T11:00:00.000000Z]; "
                            + "backfill bucket end must be at-or-before the boundary bucket floor");
            assertViewRows("""
                    sym\tprice\tts
                    a\t1.0\t2024-09-10T09:00:00.000000Z
                    a\t2.0\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testMatViewBackfillViewRefusedAtCommitAfterEarlyCheckIsRetried() throws Exception {
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
        runInContext((port) -> {
            // The frozen zone can shrink between a view block's check, as it appends, and the view's commit, as when a
            // refresh starts in between and publishes its running floor. The commit then refuses the view's frame
            // after the frames before it committed, as a write error that names the view's frame: the sender replays
            // from that frame on, and the replay lands once the check passes again. A validator on the view's writer
            // that refuses only the first commit forces that order.
            createBackfillableView("TIMESTAMP");
            final TableToken viewToken = engine.verifyTableName("v");
            final AtomicInteger userCommitChecks = new AtomicInteger();
            final MatViewBackfillValidator validator = new MatViewBackfillValidator(engine, viewToken);
            // the pool hands this tenant to the connection's writer of the view
            try (WalWriter viewWriter = engine.getWalWriter(viewToken)) {
                viewWriter.setPreCommitValidator((txnType, dedupMode, txnMinTs, txnMaxTs) -> {
                    if (txnType == WalTxnType.DATA && dedupMode == WalUtils.WAL_DEDUP_MODE_DEFAULT
                            && userCommitChecks.incrementAndGet() == 2) {
                        throw CairoException.managedZoneRefusal().put("frozen zone moved [view=v]");
                    }
                    validator.validate(txnType, dedupMode, txnMinTs, txnMaxTs);
                });
            }
            final long tSeqTxn = seqTxn("t");
            final long viewSeqTxn = seqTxn("v");
            final CopyOnWriteArrayList<SenderError> errors = new CopyOnWriteArrayList<>();
            try (QwpWebSocketSender sender = connectWs(port, errors::add)) {
                sender.table("t").longColumn("x", 1).at(parseFloorPartialTimestamp("2024-09-10T00:00"), ChronoUnit.MICROS);
                Assert.assertEquals(0, sender.flushAndGetSequence());
                sender.table("v").symbol("sym", "a").doubleColumn("price", 7.0).at(parseFloorPartialTimestamp("2024-09-10T08:00"), ChronoUnit.MICROS);
                Assert.assertEquals(1, sender.flushAndGetSequence());
                Assert.assertTrue("the replay of the view's frame must land", sender.awaitAckedFsn(1, 30_000));
            }
            Assert.assertEquals("errors: " + errors, 1, errors.size());
            final SenderError refusal = errors.get(0);
            Assert.assertSame(SenderError.Category.WRITE_ERROR, refusal.getCategory());
            Assert.assertSame(SenderError.Policy.RETRIABLE, refusal.getAppliedPolicy());
            Assert.assertEquals("frozen zone moved [view=v]", refusal.getServerMessage());
            Assert.assertEquals("the error names the view's frame", 1, refusal.getFromFsn());
            Assert.assertEquals(1, refusal.getToFsn());
            // each attempt checks the view block as it appends and at the commit
            Assert.assertEquals(4, userCommitChecks.get());
            // the replay starts at the view's frame: the frame before it, acked first, commits once
            Assert.assertEquals(tSeqTxn + 1, seqTxn("t"));
            Assert.assertEquals(viewSeqTxn + 1, seqTxn("v"));
            try (WalWriter viewWriter = engine.getWalWriter(viewToken)) {
                viewWriter.setPreCommitValidator(new MatViewBackfillValidator(engine, viewToken));
            }
            drainWalAndMatViewQueues();
            assertQuery("SELECT x FROM t").noLeakCheck().expectSize().returns("x\n1\n");
            assertViewRows("""
                    sym\tprice\tts
                    a\t7.0\t2024-09-10T08:00:00.000000Z
                    a\t1.0\t2024-09-10T09:00:00.000000Z
                    a\t2.0\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testMatViewWithoutRefreshLimitRefusedWithKnownSchema() throws Exception {
        runInContext((port) -> {
            // The sender knows the schema of a view without REFRESH LIMIT, but only the server can refuse the write.
            createViewWithoutLimit("TIMESTAMP");
            final long viewSeqTxn = seqTxn("v");
            try (QwpWebSocketSender sender = connectWs(port)) {
                LineSenderSchemaException error = Assert.assertThrows(
                        LineSenderSchemaException.class,
                        () -> sender.table("v").symbol("sym", "a").stringColumn("price", "not a number")
                );
                Assert.assertEquals(LineSenderSchemaException.Reason.INVALID_VALUE, error.getReason());
            }
            assertServerRejection(port, "v",
                    (s, t) -> s.table(t).symbol("sym", "a").stringColumn("price", "4.5")
                            .at(parseFloorPartialTimestamp("2024-09-10T08:00"), ChronoUnit.MICROS),
                    "cannot modify materialized view", "[view=v]");
            Assert.assertEquals(viewSeqTxn, seqTxn("v"));
            assertViewRows("""
                    sym\tprice\tts
                    a\t1.0\t2024-09-10T09:00:00.000000Z
                    a\t2.0\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testMixedTimestampModesMicro() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_mixed_ts";

            try (QwpWebSocketSender sender = connectWs(port)) {
                // Row 1: microsecond timestamp
                sender.table(table)
                        .longColumn("id", 1L)
                        .at(1_645_747_200_000_000L, ChronoUnit.MICROS);

                // Row 2: nanosecond timestamp
                sender.table(table)
                        .longColumn("id", 2L)
                        .at(1_645_747_201_000_000L, ChronoUnit.MICROS);

                // Row 3: server-assigned
                sender.table(table)
                        .longColumn("id", 3L)
                        .atNow();

                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("count\n3\n");
            assertQuery("SELECT id FROM " + table + " ORDER BY timestamp LIMIT 2")
                    .noLeakCheck()
                    .returnsOnce("""
                            id
                            1
                            2
                            """);
        });
    }

    @Test
    public void testMixedTimestampModesMicroTableNanoSender() throws Exception {
        runInContext((port) -> {
            // Create a table with TIMESTAMP (microsecond) designated timestamp
            String table = "test_qwp_micro_table_nano_sender";
            execute("CREATE TABLE " + table + " (" +
                    "value LONG, " +
                    "ts TIMESTAMP" +
                    ") TIMESTAMP(ts) PARTITION BY DAY WAL");

            try (QwpWebSocketSender sender = connectWs(port)) {
                // Send nanosecond timestamp to microsecond table
                long tsNanos = 1_645_747_200_123_456_789L; // 2022-02-25T00:00:00Z + some nanos
                sender.table(table)
                        .longColumn("value", 42L)
                        .at(tsNanos, ChronoUnit.NANOS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("count\n1\n");
            // Nanoseconds should be truncated to microseconds
            assertQuery("SELECT value, ts FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("""
                            value\tts
                            42\t2022-02-25T00:00:00.123456Z
                            """);
        });
    }

    @Test
    public void testMixedTimestampModesNano() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_mixed_ts_nano";

            try (QwpWebSocketSender sender = connectWs(port)) {
                // Row 1: nanosecond timestamp
                sender.table(table)
                        .longColumn("id", 1L)
                        .at(1_645_747_200_000_000_000L, ChronoUnit.NANOS);

                // Row 2: microsecond timestamp
                sender.table(table)
                        .longColumn("id", 2L)
                        .at(1_645_747_201_000_000_000L, ChronoUnit.NANOS);

                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("count\n2\n");
            assertQuery("SELECT id FROM " + table + " ORDER BY timestamp")
                    .noLeakCheck()
                    .returnsOnce("""
                            id
                            1
                            2
                            """);
        });
    }

    @Test
    public void testMixedTimestampModesNanoTableMicroSender() throws Exception {
        runInContext((port) -> {
            // Create a table with TIMESTAMP_NS (nanosecond) designated timestamp
            String table = "test_qwp_nano_table_micro_sender";
            execute("CREATE TABLE " + table + " (" +
                    "value LONG, " +
                    "ts TIMESTAMP_NS" +
                    ") TIMESTAMP(ts) PARTITION BY DAY WAL");

            try (QwpWebSocketSender sender = connectWs(port)) {
                // Send microsecond timestamp to nanosecond table
                long tsMicros = 1_645_747_200_111_111L; // 2022-02-25T00:00:00Z + some micros
                sender.table(table)
                        .longColumn("value", 99L)
                        .at(tsMicros, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("count\n1\n");
            // Microseconds should be scaled to nanoseconds
            assertQuery("SELECT value, ts FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("""
                            value\tts
                            99\t2022-02-25T00:00:00.111111000Z
                            """);
        });
    }

    @Test
    public void testMixedTimestampServerTimeLessThanExplicit() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_mixed_ts_future";

            // Send explicit timestamps far in the future (year 3000) mixed with
            // atNow. Server time (~2026) is less than the explicit timestamps,
            // covering the serverTimestamp < minTimestamp branch.
            long futureTs1 = 32_503_680_000_000_000L; // ~year 3000 in micros
            long futureTs2 = futureTs1 + 1_000_000L;
            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(table)
                        .longColumn("id", 1L)
                        .at(futureTs1, ChronoUnit.MICROS);
                sender.table(table)
                        .longColumn("id", 2L)
                        .at(futureTs2, ChronoUnit.MICROS);
                sender.table(table)
                        .longColumn("id", 3L)
                        .atNow();
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("count\n3\n");
        });
    }

    @Test
    public void testMultipleRowsAndBatching() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_multiple_rows";

            int rowCount = 1000;
            try (QwpWebSocketSender sender = connectWs(port)) {
                for (int i = 0; i < rowCount; i++) {
                    sender.table(table)
                            .symbol("sym", "s" + (i % 10))
                            .longColumn("val", i)
                            .doubleColumn("dbl", i * 1.5)
                            .at((long) (i + 1) * 1_000_000, ChronoUnit.MICROS);
                }
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("count\n" + rowCount + "\n");
        });
    }

    @Test
    public void testNullColumnNameRejected() throws Exception {
        runInContext((port) -> {
            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table("ws_null_col_name");
                assertSchemaError(LineSenderSchemaException.Reason.INVALID_VALUE,
                        () -> sender.longColumn(null, 42),
                        "table=ws_null_col_name", "inputType=LONG", "detail=invalid column name");
                sender.cancelRow();
            }
        });
    }

    @Test
    public void testNullDouble() throws Exception {
        runInContext((port) -> {
            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table("test_null_double")
                        .doubleColumn("value", 3.14)
                        .at(1_000_000_000_000L, ChronoUnit.MICROS);
                // NaN is the NULL sentinel for DOUBLE columns
                sender.table("test_null_double")
                        .doubleColumn("value", Double.NaN)
                        .at(1_000_000_000_001L, ChronoUnit.MICROS);
                sender.table("test_null_double")
                        .doubleColumn("value", 2.72)
                        .at(1_000_000_000_002L, ChronoUnit.MICROS);
            }

            drainWalQueue();
            assertQuery("SELECT value FROM test_null_double ORDER BY timestamp")
                    .noLeakCheck()
                    .returnsOnce("""
                            value
                            3.14
                            null
                            2.72
                            """);
            assertQuery("SELECT count() FROM test_null_double WHERE value IS NULL")
                    .noLeakCheck()
                    .returnsOnce("count\n1\n");
        });
    }

    @Test
    public void testNullLong() throws Exception {
        runInContext((port) -> {
            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table("test_null_long")
                        .longColumn("value", 42L)
                        .at(1_000_000_000_000L, ChronoUnit.MICROS);
                // Long.MIN_VALUE is the NULL sentinel for LONG columns
                sender.table("test_null_long")
                        .longColumn("value", Long.MIN_VALUE)
                        .at(1_000_000_000_001L, ChronoUnit.MICROS);
                sender.table("test_null_long")
                        .longColumn("value", 99L)
                        .at(1_000_000_000_002L, ChronoUnit.MICROS);
            }

            drainWalQueue();
            assertQuery("SELECT value FROM test_null_long ORDER BY timestamp")
                    .noLeakCheck()
                    .returnsOnce("""
                            value
                            42
                            null
                            99
                            """);
            assertQuery("SELECT count() FROM test_null_long WHERE value IS NULL")
                    .noLeakCheck()
                    .returnsOnce("count\n1\n");
        });
    }

    @Test
    public void testNullMixed() throws Exception {
        runInContext((port) -> {
            try (QwpWebSocketSender sender = connectWs(port)) {
                for (int i = 0; i < 20; i++) {
                    sender.table("test_null_mixed")
                            .stringColumn("s", i % 2 == 0 ? "val_" + i : null)
                            .longColumn("l", i % 3 == 0 ? Long.MIN_VALUE : i)
                            .doubleColumn("d", i % 4 == 0 ? Double.NaN : i * 1.5)
                            .at(1_000_000_000_000L + i * 1000L, ChronoUnit.MICROS);
                }
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM test_null_mixed")
                    .noLeakCheck()
                    .returnsOnce("count\n20\n");
            // 10 odd rows have null strings
            assertQuery("SELECT count() FROM test_null_mixed WHERE s IS NULL")
                    .noLeakCheck()
                    .returnsOnce("count\n10\n");
            // Rows 0, 3, 6, 9, 12, 15, 18 -> 7 null longs
            assertQuery("SELECT count() FROM test_null_mixed WHERE l IS NULL")
                    .noLeakCheck()
                    .returnsOnce("count\n7\n");
            // Rows 0, 4, 8, 12, 16 -> 5 null doubles
            assertQuery("SELECT count() FROM test_null_mixed WHERE d IS NULL")
                    .noLeakCheck()
                    .returnsOnce("count\n5\n");
        });
    }

    @Test
    public void testNullString() throws Exception {
        runInContext((port) -> {
            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table("test_null_string")
                        .stringColumn("message", "hello")
                        .at(1_000_000_000_000L, ChronoUnit.MICROS);
                sender.table("test_null_string")
                        .stringColumn("message", null)
                        .at(1_000_000_000_001L, ChronoUnit.MICROS);
                sender.table("test_null_string")
                        .stringColumn("message", "world")
                        .at(1_000_000_000_002L, ChronoUnit.MICROS);
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM test_null_string")
                    .noLeakCheck()
                    .returnsOnce("count\n3\n");
            assertQuery("SELECT count() FROM test_null_string WHERE message IS NULL")
                    .noLeakCheck()
                    .returnsOnce("count\n1\n");
            assertQuery("SELECT count() FROM test_null_string WHERE message IS NOT NULL")
                    .noLeakCheck()
                    .returnsOnce("count\n2\n");
        });
    }

    @Test
    public void testNullStringCoercion() throws Exception {
        runInContext((port) -> {
            // boolean: null string -> false
            String boolTable = "test_qwp_null_string_to_boolean";
            execute("CREATE TABLE " + boolTable + " (b BOOLEAN, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(boolTable).stringColumn("b", "true").at(1_000_000, ChronoUnit.MICROS);
                sender.table(boolTable).stringColumn("b", null).at(2_000_000, ChronoUnit.MICROS);
                sender.flush();
            }
            drainWalQueue();
            assertQuery("SELECT b, ts FROM " + boolTable + " ORDER BY ts")
                    .noLeakCheck()
                    .returnsOnce("b\tts\ntrue\t1970-01-01T00:00:01.000000Z\nfalse\t1970-01-01T00:00:02.000000Z\n");

            // byte: null string -> 0
            String byteTable = "test_qwp_null_string_to_byte";
            execute("CREATE TABLE " + byteTable + " (b BYTE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(byteTable).stringColumn("b", "42").at(1_000_000, ChronoUnit.MICROS);
                sender.table(byteTable).stringColumn("b", null).at(2_000_000, ChronoUnit.MICROS);
                sender.flush();
            }
            drainWalQueue();
            assertQuery("SELECT b, ts FROM " + byteTable + " ORDER BY ts")
                    .noLeakCheck()
                    .returnsOnce("b\tts\n42\t1970-01-01T00:00:01.000000Z\n0\t1970-01-01T00:00:02.000000Z\n");

            // char: null string -> empty
            String charTable = "test_qwp_null_string_to_char";
            execute("CREATE TABLE " + charTable + " (c CHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(charTable).stringColumn("c", "A").at(1_000_000, ChronoUnit.MICROS);
                sender.table(charTable).stringColumn("c", null).at(2_000_000, ChronoUnit.MICROS);
                sender.flush();
            }
            drainWalQueue();
            assertQuery("SELECT c, ts FROM " + charTable + " ORDER BY ts")
                    .noLeakCheck()
                    .returnsOnce("c\tts\nA\t1970-01-01T00:00:01.000000Z\n\t1970-01-01T00:00:02.000000Z\n");

            // date: null string -> empty
            String dateTable = "test_qwp_null_string_to_date";
            execute("CREATE TABLE " + dateTable + " (d DATE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(dateTable).stringColumn("d", "2022-02-25T00:00:00.000Z").at(1_000_000, ChronoUnit.MICROS);
                sender.table(dateTable).stringColumn("d", null).at(2_000_000, ChronoUnit.MICROS);
                sender.flush();
            }
            drainWalQueue();
            assertQuery("SELECT d, ts FROM " + dateTable + " ORDER BY ts")
                    .noLeakCheck()
                    .returnsOnce("d\tts\n2022-02-25T00:00:00.000Z\t1970-01-01T00:00:01.000000Z\n\t1970-01-01T00:00:02.000000Z\n");

            // decimal: null string -> empty
            String decTable = "test_qwp_null_string_to_decimal";
            execute("CREATE TABLE " + decTable + " (d DECIMAL(18,2), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(decTable).stringColumn("d", "123.45").at(1_000_000, ChronoUnit.MICROS);
                sender.table(decTable).stringColumn("d", null).at(2_000_000, ChronoUnit.MICROS);
                sender.flush();
            }
            drainWalQueue();
            assertQuery("SELECT d, ts FROM " + decTable + " ORDER BY ts")
                    .noLeakCheck()
                    .returnsOnce("d\tts\n123.45\t1970-01-01T00:00:01.000000Z\n\t1970-01-01T00:00:02.000000Z\n");

            // float: null string -> null
            String floatTable = "test_qwp_null_string_to_float";
            execute("CREATE TABLE " + floatTable + " (f FLOAT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(floatTable).stringColumn("f", "3.14").at(1_000_000, ChronoUnit.MICROS);
                sender.table(floatTable).stringColumn("f", null).at(2_000_000, ChronoUnit.MICROS);
                sender.flush();
            }
            drainWalQueue();
            assertQuery("SELECT f, ts FROM " + floatTable + " ORDER BY ts")
                    .noLeakCheck()
                    .returnsOnce("f\tts\n3.14\t1970-01-01T00:00:01.000000Z\nnull\t1970-01-01T00:00:02.000000Z\n");

            // geohash: null string -> empty
            String geoTable = "test_qwp_null_string_to_geohash";
            execute("CREATE TABLE " + geoTable + " (g GEOHASH(5c), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(geoTable).stringColumn("g", "s09wh").at(1_000_000, ChronoUnit.MICROS);
                sender.table(geoTable).stringColumn("g", null).at(2_000_000, ChronoUnit.MICROS);
                sender.flush();
            }
            drainWalQueue();
            assertQuery("SELECT g, ts FROM " + geoTable + " ORDER BY ts")
                    .noLeakCheck()
                    .returnsOnce("g\tts\ns09wh\t1970-01-01T00:00:01.000000Z\n\t1970-01-01T00:00:02.000000Z\n");

            // int/long/double: null string -> null
            String numTable = "test_qwp_null_string_to_numeric";
            execute("CREATE TABLE " + numTable + " (i INT, l LONG, d DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(numTable).stringColumn("i", "42").stringColumn("l", "100").stringColumn("d", "3.14").at(1_000_000, ChronoUnit.MICROS);
                sender.table(numTable).stringColumn("i", null).stringColumn("l", null).stringColumn("d", null).at(2_000_000, ChronoUnit.MICROS);
                sender.flush();
            }
            drainWalQueue();
            assertQuery("SELECT i, l, d, ts FROM " + numTable + " ORDER BY ts")
                    .noLeakCheck()
                    .returnsOnce("i\tl\td\tts\n42\t100\t3.14\t1970-01-01T00:00:01.000000Z\nnull\tnull\tnull\t1970-01-01T00:00:02.000000Z\n");

            // long256: null string -> empty
            String l256Table = "test_qwp_null_string_to_long256";
            execute("CREATE TABLE " + l256Table + " (l LONG256, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(l256Table).stringColumn("l", "0x01").at(1_000_000, ChronoUnit.MICROS);
                sender.table(l256Table).stringColumn("l", null).at(2_000_000, ChronoUnit.MICROS);
                sender.flush();
            }
            drainWalQueue();
            assertQuery("SELECT l, ts FROM " + l256Table + " ORDER BY ts")
                    .noLeakCheck()
                    .returnsOnce("l\tts\n0x01\t1970-01-01T00:00:01.000000Z\n\t1970-01-01T00:00:02.000000Z\n");

            // short: null string -> 0
            String shortTable = "test_qwp_null_string_to_short";
            execute("CREATE TABLE " + shortTable + " (s SHORT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(shortTable).stringColumn("s", "42").at(1_000_000, ChronoUnit.MICROS);
                sender.table(shortTable).stringColumn("s", null).at(2_000_000, ChronoUnit.MICROS);
                sender.flush();
            }
            drainWalQueue();
            assertQuery("SELECT s, ts FROM " + shortTable + " ORDER BY ts")
                    .noLeakCheck()
                    .returnsOnce("s\tts\n42\t1970-01-01T00:00:01.000000Z\n0\t1970-01-01T00:00:02.000000Z\n");

            // symbol: null string -> empty
            String symTable = "test_qwp_null_string_to_symbol";
            execute("CREATE TABLE " + symTable + " (s SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(symTable).stringColumn("s", "alpha").at(1_000_000, ChronoUnit.MICROS);
                sender.table(symTable).stringColumn("s", null).at(2_000_000, ChronoUnit.MICROS);
                sender.flush();
            }
            drainWalQueue();
            assertQuery("SELECT s, ts FROM " + symTable + " ORDER BY ts")
                    .noLeakCheck()
                    .returnsOnce("s\tts\nalpha\t1970-01-01T00:00:01.000000Z\n\t1970-01-01T00:00:02.000000Z\n");

            // timestamp: null string -> empty
            String tsTable = "test_qwp_null_string_to_timestamp";
            execute("CREATE TABLE " + tsTable + " (t TIMESTAMP, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(tsTable).stringColumn("t", "2022-02-25T00:00:00.000000Z").at(1_000_000, ChronoUnit.MICROS);
                sender.table(tsTable).stringColumn("t", null).at(2_000_000, ChronoUnit.MICROS);
                sender.flush();
            }
            drainWalQueue();
            assertQuery("SELECT t, ts FROM " + tsTable + " ORDER BY ts")
                    .noLeakCheck()
                    .returnsOnce("t\tts\n2022-02-25T00:00:00.000000Z\t1970-01-01T00:00:01.000000Z\n\t1970-01-01T00:00:02.000000Z\n");

            // timestamp_ns: null string -> empty
            String tsNsTable = "test_qwp_null_string_to_timestamp_ns";
            execute("CREATE TABLE " + tsNsTable + " (t TIMESTAMP_NS, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(tsNsTable).stringColumn("t", "2022-02-25T00:00:00.000000Z").at(1_000_000, ChronoUnit.MICROS);
                sender.table(tsNsTable).stringColumn("t", null).at(2_000_000, ChronoUnit.MICROS);
                sender.flush();
            }
            drainWalQueue();
            assertQuery("SELECT t, ts FROM " + tsNsTable + " ORDER BY ts")
                    .noLeakCheck()
                    .returnsOnce("t\tts\n2022-02-25T00:00:00.000000000Z\t1970-01-01T00:00:01.000000Z\n\t1970-01-01T00:00:02.000000Z\n");

            // uuid: null string -> empty
            String uuidTable = "test_qwp_null_string_to_uuid";
            execute("CREATE TABLE " + uuidTable + " (u UUID, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(uuidTable).stringColumn("u", "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11").at(1_000_000, ChronoUnit.MICROS);
                sender.table(uuidTable).stringColumn("u", null).at(2_000_000, ChronoUnit.MICROS);
                sender.flush();
            }
            drainWalQueue();
            assertQuery("SELECT u, ts FROM " + uuidTable + " ORDER BY ts")
                    .noLeakCheck()
                    .returnsOnce("u\tts\na0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11\t1970-01-01T00:00:01.000000Z\n\t1970-01-01T00:00:02.000000Z\n");

            // varchar: null string -> empty
            String varcharTable = "test_qwp_null_string_to_varchar";
            execute("CREATE TABLE " + varcharTable + " (v VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(varcharTable).stringColumn("v", "hello").at(1_000_000, ChronoUnit.MICROS);
                sender.table(varcharTable).stringColumn("v", null).at(2_000_000, ChronoUnit.MICROS);
                sender.flush();
            }
            drainWalQueue();
            assertQuery("SELECT v, ts FROM " + varcharTable + " ORDER BY ts")
                    .noLeakCheck()
                    .returnsOnce("v\tts\nhello\t1970-01-01T00:00:01.000000Z\n\t1970-01-01T00:00:02.000000Z\n");
        });
    }

    @Test
    public void testNullSymbolCoercion() throws Exception {
        runInContext((port) -> {
            // null symbol to STRING
            String strTable = "test_qwp_null_symbol_to_string";
            execute("CREATE TABLE " + strTable + " (s STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(strTable).symbol("s", "hello").at(1_000_000, ChronoUnit.MICROS);
                sender.table(strTable).symbol("s", null).at(2_000_000, ChronoUnit.MICROS);
                sender.flush();
            }
            drainWalQueue();
            assertQuery("SELECT s, ts FROM " + strTable + " ORDER BY ts")
                    .noLeakCheck()
                    .returnsOnce("s\tts\nhello\t1970-01-01T00:00:01.000000Z\n\t1970-01-01T00:00:02.000000Z\n");

            // null symbol to SYMBOL
            String symTable = "test_qwp_null_symbol_to_symbol";
            execute("CREATE TABLE " + symTable + " (s SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(symTable).symbol("s", "alpha").at(1_000_000, ChronoUnit.MICROS);
                sender.table(symTable).symbol("s", null).at(2_000_000, ChronoUnit.MICROS);
                sender.flush();
            }
            drainWalQueue();
            assertQuery("SELECT s, ts FROM " + symTable + " ORDER BY ts")
                    .noLeakCheck()
                    .returnsOnce("s\tts\nalpha\t1970-01-01T00:00:01.000000Z\n\t1970-01-01T00:00:02.000000Z\n");

            // null symbol to VARCHAR
            String varcharTable = "test_qwp_null_symbol_to_varchar";
            execute("CREATE TABLE " + varcharTable + " (v VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(varcharTable).symbol("v", "hello").at(1_000_000, ChronoUnit.MICROS);
                sender.table(varcharTable).symbol("v", null).at(2_000_000, ChronoUnit.MICROS);
                sender.flush();
            }
            drainWalQueue();
            assertQuery("SELECT v, ts FROM " + varcharTable + " ORDER BY ts")
                    .noLeakCheck()
                    .returnsOnce("v\tts\nhello\t1970-01-01T00:00:01.000000Z\n\t1970-01-01T00:00:02.000000Z\n");
        });
    }

    @Test
    public void testNullTableNameRejected() throws Exception {
        runInContext((port) -> {
            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(null)
                        .longColumn("value", 42)
                        .at(1_000_000_000_000L, ChronoUnit.MICROS);
                Assert.fail("Expected LineSenderException for null table name");
            } catch (LineSenderException e) {
                Assert.assertTrue("Error should mention empty table name: " + e.getMessage(),
                        e.getMessage().contains("table name cannot be empty"));
            }
        });
    }

    @Test
    public void testOmittedColumns() throws Exception {
        runInContext((port) -> {
            execute("""
                    CREATE TABLE omit_all (
                        bool_col BOOLEAN,
                        byte_col BYTE,
                        char_col CHAR,
                        double_col DOUBLE,
                        float_col FLOAT,
                        int_col INT,
                        long256_col LONG256,
                        long_col LONG,
                        short_col SHORT,
                        string_col STRING,
                        symbol_col SYMBOL,
                        timestamp_col TIMESTAMP,
                        uuid_col UUID,
                        varchar_col VARCHAR,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY WAL""");

            UUID uuid1 = UUID.fromString("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11");
            UUID uuid2 = UUID.fromString("11111111-2222-3333-4444-555555555555");
            long tsMicros = 1_645_747_200_000_000L;

            try (QwpWebSocketSender sender = connectWs(port)) {
                // row 1: all columns set
                sender.table("omit_all")
                        .boolColumn("bool_col", true)
                        .byteColumn("byte_col", (byte) 1)
                        .charColumn("char_col", 'A')
                        .doubleColumn("double_col", 1.5)
                        .floatColumn("float_col", 1.5f)
                        .intColumn("int_col", 42)
                        .long256Column("long256_col", 1, 0, 0, 0)
                        .longColumn("long_col", 100L)
                        .shortColumn("short_col", (short) 100)
                        .stringColumn("string_col", "hello")
                        .symbol("symbol_col", "alpha")
                        .timestampColumn("timestamp_col", tsMicros, ChronoUnit.MICROS)
                        .uuidColumn("uuid_col", uuid1.getLeastSignificantBits(), uuid1.getMostSignificantBits())
                        .stringColumn("varchar_col", "hello")
                        .at(1_000_000_000_000L, ChronoUnit.MICROS);

                // row 2: all columns omitted
                sender.table("omit_all")
                        .at(1_000_000_000_001L, ChronoUnit.MICROS);

                // row 3: all columns set with different values
                sender.table("omit_all")
                        .boolColumn("bool_col", false)
                        .byteColumn("byte_col", (byte) -1)
                        .charColumn("char_col", 'Z')
                        .doubleColumn("double_col", -2.5)
                        .floatColumn("float_col", -2.5f)
                        .intColumn("int_col", -100)
                        .long256Column("long256_col", 0, 0, 0, 2)
                        .longColumn("long_col", -200L)
                        .shortColumn("short_col", (short) -200)
                        .stringColumn("string_col", "world")
                        .symbol("symbol_col", "beta")
                        .timestampColumn("timestamp_col", tsMicros + 1_000_000L, ChronoUnit.MICROS)
                        .uuidColumn("uuid_col", uuid2.getLeastSignificantBits(), uuid2.getMostSignificantBits())
                        .stringColumn("varchar_col", "world")
                        .at(1_000_000_000_002L, ChronoUnit.MICROS);

                // row 4: all columns omitted
                sender.table("omit_all")
                        .at(1_000_000_000_003L, ChronoUnit.MICROS);
            }

            drainWalQueue();

            assertQuery("SELECT bool_col FROM omit_all ORDER BY ts")
                    .noLeakCheck()
                    .returnsOnce("bool_col\ntrue\nfalse\nfalse\nfalse\n");
            assertQuery("SELECT byte_col FROM omit_all ORDER BY ts")
                    .noLeakCheck()
                    .returnsOnce("byte_col\n1\n0\n-1\n0\n");
            assertQuery("SELECT char_col FROM omit_all ORDER BY ts")
                    .noLeakCheck()
                    .returnsOnce("char_col\nA\n\nZ\n\n");
            assertQuery("SELECT double_col FROM omit_all ORDER BY ts")
                    .noLeakCheck()
                    .returnsOnce("double_col\n1.5\nnull\n-2.5\nnull\n");
            assertQuery("SELECT float_col FROM omit_all ORDER BY ts")
                    .noLeakCheck()
                    .returnsOnce("float_col\n1.5\nnull\n-2.5\nnull\n");
            assertQuery("SELECT int_col FROM omit_all ORDER BY ts")
                    .noLeakCheck()
                    .returnsOnce("int_col\n42\nnull\n-100\nnull\n");
            assertQuery("SELECT long256_col FROM omit_all ORDER BY ts")
                    .noLeakCheck()
                    .returnsOnce("long256_col\n0x01\n\n0x02000000000000000000000000000000000000000000000000\n\n");
            assertQuery("SELECT long_col FROM omit_all ORDER BY ts")
                    .noLeakCheck()
                    .returnsOnce("long_col\n100\nnull\n-200\nnull\n");
            assertQuery("SELECT short_col FROM omit_all ORDER BY ts")
                    .noLeakCheck()
                    .returnsOnce("short_col\n100\n0\n-200\n0\n");
            assertQuery("SELECT string_col FROM omit_all ORDER BY ts")
                    .noLeakCheck()
                    .returnsOnce("string_col\nhello\n\nworld\n\n");
            assertQuery("SELECT symbol_col FROM omit_all ORDER BY ts")
                    .noLeakCheck()
                    .returnsOnce("symbol_col\nalpha\n\nbeta\n\n");
            assertQuery("SELECT timestamp_col FROM omit_all ORDER BY ts")
                    .noLeakCheck()
                    .returnsOnce("timestamp_col\n2022-02-25T00:00:00.000000Z\n\n2022-02-25T00:00:01.000000Z\n\n");
            assertQuery("SELECT uuid_col FROM omit_all ORDER BY ts")
                    .noLeakCheck()
                    .returnsOnce("uuid_col\na0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11\n\n11111111-2222-3333-4444-555555555555\n\n");
            assertQuery("SELECT varchar_col FROM omit_all ORDER BY ts")
                    .noLeakCheck()
                    .returnsOnce("varchar_col\nhello\n\nworld\n\n");
        });
    }

    @Test
    public void testOutOfOrderTimestamps() throws Exception {
        runInContext((port) -> {
            int rowCount = 5000;
            int batchSize = 500;
            long baseTs = 1_000_000_000_000L;
            long step = 1000L;

            try (QwpWebSocketSender sender = connectWs(port)) {
                // Send rows with descending timestamps so every row is out of order
                for (int i = 0; i < rowCount; i++) {
                    long ts = baseTs + (rowCount - 1 - i) * step;
                    sender.table("ooo_test")
                            .symbol("sym", "s" + (i % 10))
                            .longColumn("val", i)
                            .doubleColumn("dbl", i * 1.5)
                            .at(ts, ChronoUnit.MICROS);

                    if ((i + 1) % batchSize == 0) {
                        sender.flush();
                    }
                }
                sender.flush();
            }

            drainWalQueue();

            assertQuery("SELECT count() FROM ooo_test")
                    .noLeakCheck()
                    .returnsOnce("count\n" + rowCount + "\n");

            // Verify data is sorted by timestamp after ingestion
            assertQuery("SELECT val FROM ooo_test ORDER BY timestamp LIMIT 5")
                    .noLeakCheck()
                    .returnsOnce("""
                            val
                            4999
                            4998
                            4997
                            4996
                            4995
                            """);

            // Verify the last rows
            assertQuery("SELECT val FROM ooo_test ORDER BY timestamp DESC LIMIT 5")
                    .noLeakCheck()
                    .returnsOnce("""
                            val
                            0
                            1
                            2
                            3
                            4
                            """);
        });
    }

    @Test
    public void testSameColumnNameDifferentTypesDifferentTables() throws Exception {
        runInContext((port) -> {
            try (QwpWebSocketSender sender = connectWs(port)) {
                for (int i = 0; i < 10; i++) {
                    // table A: "value" is LONG
                    sender.table("schema_iso_a")
                            .longColumn("value", i * 100L)
                            .at(1_000_000_000_000L + i * 1000L, ChronoUnit.MICROS);
                    // table B: "value" is DOUBLE
                    sender.table("schema_iso_b")
                            .doubleColumn("value", i * 1.5)
                            .at(1_000_000_000_000L + i * 1000L, ChronoUnit.MICROS);
                }
            }

            drainWalQueue();
            drainWalQueue();

            // verify row counts
            assertQuery("SELECT count() FROM schema_iso_a")
                    .noLeakCheck()
                    .returnsOnce("count\n10\n");
            assertQuery("SELECT count() FROM schema_iso_b")
                    .noLeakCheck()
                    .returnsOnce("count\n10\n");

            // verify table A stores LONG values
            assertQuery("SELECT value FROM schema_iso_a ORDER BY timestamp LIMIT 3")
                    .noLeakCheck()
                    .returnsOnce("""
                            value
                            0
                            100
                            200
                            """);

            // verify table B stores DOUBLE values
            assertQuery("SELECT value FROM schema_iso_b ORDER BY timestamp LIMIT 3")
                    .noLeakCheck()
                    .returnsOnce("""
                            value
                            0.0
                            1.5
                            3.0
                            """);
        });
    }

    @Test
    public void testSenderBuilderWebSocket() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_sender_builder_ws";

            try (Sender sender = Sender.builder(Sender.Transport.WEBSOCKET)
                    .address("localhost:" + port)
                    .build()) {
                sender.table(table)
                        .symbol("city", "London")
                        .doubleColumn("temp", 22.5)
                        .longColumn("humidity", 48)
                        .boolColumn("sunny", true)
                        .stringColumn("note", "clear sky")
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.table(table)
                        .symbol("city", "Berlin")
                        .doubleColumn("temp", 18.3)
                        .longColumn("humidity", 65)
                        .boolColumn("sunny", false)
                        .stringColumn("note", "overcast")
                        .at(2_000_000, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("count\n2\n");
            assertQuery("SELECT city, temp, humidity, sunny, note, timestamp FROM " + table + " ORDER BY timestamp")
                    .noLeakCheck()
                    .returnsOnce("""
                            city\ttemp\thumidity\tsunny\tnote\ttimestamp
                            London\t22.5\t48\ttrue\tclear sky\t1970-01-01T00:00:01.000000Z
                            Berlin\t18.3\t65\tfalse\tovercast\t1970-01-01T00:00:02.000000Z
                            """);
        });
    }

    @Test
    public void testShort() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_short";

            try (QwpWebSocketSender sender = connectWs(port)) {
                // Short.MIN_VALUE is the null sentinel for SHORT
                sender.table(table)
                        .shortColumn("s", Short.MIN_VALUE)
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.table(table)
                        .shortColumn("s", (short) 0)
                        .at(2_000_000, ChronoUnit.MICROS);
                sender.table(table)
                        .shortColumn("s", Short.MAX_VALUE)
                        .at(3_000_000, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("count\n3\n");
        });
    }

    @Test
    public void testString() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_string";

            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(table)
                        .stringColumn("message", "Hello, World!")
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.table(table)
                        .stringColumn("message", "")
                        .at(2_000_000, ChronoUnit.MICROS);
                sender.table(table)
                        .stringColumn("message", "unicode: éàü")
                        .at(3_000_000, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("count\n3\n");
            assertQuery("SELECT message FROM " + table + " ORDER BY timestamp")
                    .noLeakCheck()
                    .returnsOnce("""
                            message
                            Hello, World!
                            \
                            
                            unicode: éàü
                            """);
        });
    }

    @Test
    public void testStringValueForDoubleColumnRejectedLocally() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_string_to_double_status";

            try (QwpWebSocketSender sender = QwpWebSocketSender.connect("localhost", port)) {
                sender.table(table)
                        .doubleColumn("px", 1.5)
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.flush();
            }
            drainWalQueue();

            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(table);
                assertSchemaError(LineSenderSchemaException.Reason.INVALID_VALUE,
                        () -> sender.stringColumn("px", "not-a-double"),
                        "table=" + table, "column=px", "inputType=STRING",
                        "targetType=DOUBLE", "detail=invalid numeric text");
                sender.cancelRow();
                sender.table(table)
                        .doubleColumn("px", 2.5)
                        .at(3_000_000, ChronoUnit.MICROS);
                sender.flush();
            }
            drainWalQueue();

            assertQuery("SELECT px, timestamp FROM " + table + " ORDER BY timestamp")
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .expectSize()
                    .returns("""
                            px\ttimestamp
                            1.5\t1970-01-01T00:00:01.000000Z
                            2.5\t1970-01-01T00:00:03.000000Z
                            """);
        });
    }

    @Test
    public void testSymbol() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_symbol";

            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(table)
                        .symbol("s", "alpha")
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.table(table)
                        .symbol("s", "beta")
                        .at(2_000_000, ChronoUnit.MICROS);
                // repeated value reuses dictionary entry
                sender.table(table)
                        .symbol("s", "alpha")
                        .at(3_000_000, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("count\n3\n");
            assertQuery("SELECT s, timestamp FROM " + table + " ORDER BY timestamp")
                    .noLeakCheck()
                    .returnsOnce("""
                            s\ttimestamp
                            alpha\t1970-01-01T00:00:01.000000Z
                            beta\t1970-01-01T00:00:02.000000Z
                            alpha\t1970-01-01T00:00:03.000000Z
                            """);
        });
    }

    @Test
    public void testTimestampMicros() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_timestamp_micros";

            try (QwpWebSocketSender sender = connectWs(port)) {
                long tsMicros = 1_645_747_200_000_000L; // 2022-02-25T00:00:00Z in micros
                sender.table(table)
                        .timestampColumn("ts_col", tsMicros, ChronoUnit.MICROS)
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("count\n1\n");
        });
    }

    @Test
    public void testTimestampMicrosToNanos() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_timestamp_micros_to_nanos";
            execute("CREATE TABLE " + table + " (" +
                    "ts_col TIMESTAMP_NS, " +
                    "ts TIMESTAMP" +
                    ") TIMESTAMP(ts) PARTITION BY DAY WAL");

            try (QwpWebSocketSender sender = connectWs(port)) {
                long tsMicros = 1_645_747_200_111_111L; // 2022-02-25T00:00:00Z
                sender.table(table)
                        .timestampColumn("ts_col", tsMicros, ChronoUnit.MICROS)
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("count\n1\n");
            // Microseconds scaled to nanoseconds
            assertQuery("SELECT ts_col, ts FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("""
                            ts_col\tts
                            2022-02-25T00:00:00.111111000Z\t1970-01-01T00:00:01.000000Z
                            """);
        });
    }

    @Test
    public void testTimestampMicrosBeyondCeilingIsTerminal() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_ts_micros_beyond_ceiling";
            execute("CREATE TABLE " + table + " (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");

            // 10000-01-01T00:00:00Z, one past the 9999-12-31 ceiling of a micros designated timestamp
            assertDesignatedTimestampRefusalIsTerminal(port, table,
                    (s, t) -> s.table(t).longColumn("v", 1L).at(Micros.YEAR_10000, ChronoUnit.MICROS),
                    "designated timestamp beyond 9999-12-31 is not allowed", "column=ts, value=253402300800000000");
        });
    }

    @Test
    public void testTimestampMicrosToNanosBeyondCeilingIsTerminal() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_ts_micros_to_nanos_beyond_ceiling";
            execute("CREATE TABLE " + table + " (v LONG, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY WAL");

            // Wire micros into a nanos column takes the conversion path. The value scales to nanos
            // without overflowing a long, yet lands one micro past the 2261-12-31 ceiling.
            long beyondCeilingMicros = CommonUtils.MAX_TIMESTAMP / 1000 + 1;
            assertDesignatedTimestampRefusalIsTerminal(port, table,
                    (s, t) -> s.table(t).longColumn("v", 1L).at(beyondCeilingMicros, ChronoUnit.MICROS),
                    "designated timestamp_ns before 1970-01-01 and beyond 2261-12-31 23:59:59.999999999 is not allowed",
                    "column=ts, value=9214646400000000000");
        });
    }

    @Test
    public void testTimestampNanosBeforeEpochIsTerminal() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_ts_nanos_before_epoch";
            execute("CREATE TABLE " + table + " (v LONG, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY WAL");

            assertDesignatedTimestampRefusalIsTerminal(port, table,
                    (s, t) -> s.table(t).longColumn("v", 1L).at(-1L, ChronoUnit.NANOS),
                    "designated timestamp_ns before 1970-01-01 and beyond 2261-12-31 23:59:59.999999999 is not allowed",
                    "column=ts, value=-1");
        });
    }

    @Test
    public void testTimestampNanosBeyondCeilingIsTerminal() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_ts_nanos_beyond_ceiling";
            execute("CREATE TABLE " + table + " (v LONG, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY WAL");

            // one nano past the 2261-12-31 23:59:59.999999999 ceiling of a nanos designated timestamp
            assertDesignatedTimestampRefusalIsTerminal(port, table,
                    (s, t) -> s.table(t).longColumn("v", 1L).at(CommonUtils.MAX_TIMESTAMP + 1, ChronoUnit.NANOS),
                    "designated timestamp_ns before 1970-01-01 and beyond 2261-12-31 23:59:59.999999999 is not allowed",
                    "column=ts, value=9214646400000000000");
        });
    }

    @Test
    public void testTimestampMicrosToNanosDesignatedOverflow() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_ts_overflow";
            // Create table with nanos designated timestamp
            execute("CREATE TABLE " + table + " (v LONG, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY WAL");

            // Send a micros timestamp that overflows when converted to nanos.
            // The threshold is Long.MAX_VALUE / 1000 = 9_223_372_036_854_775.
            long overflowMicros = Long.MAX_VALUE / 1000 + 1;
            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(table).longColumn("v", 1L);
                assertSchemaError(LineSenderSchemaException.Reason.INVALID_VALUE,
                        () -> sender.at(overflowMicros, ChronoUnit.MICROS),
                        "table=" + table, "inputType=TIMESTAMP", "targetType=TIMESTAMP_NS",
                        "detail=value is outside target timestamp range");
                sender.cancelRow();
            }
        });
    }

    @Test
    public void testTimestampNanos() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_timestamp_nanos";

            try (QwpWebSocketSender sender = connectWs(port)) {
                long tsNanos = 1_645_747_200_000_000_000L; // 2022-02-25T00:00:00Z in nanos
                sender.table(table)
                        .timestampColumn("ts_col", tsNanos, ChronoUnit.NANOS)
                        .at(tsNanos, ChronoUnit.NANOS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("count\n1\n");
        });
    }

    @Test
    public void testTimestampNanosToMicros() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_timestamp_nanos_to_micros";
            execute("CREATE TABLE " + table + " (" +
                    "ts_col TIMESTAMP, " +
                    "ts TIMESTAMP" +
                    ") TIMESTAMP(ts) PARTITION BY DAY WAL");

            try (QwpWebSocketSender sender = connectWs(port)) {
                long tsNanos = 1_645_747_200_123_456_789L;
                sender.table(table)
                        .timestampColumn("ts_col", tsNanos, ChronoUnit.NANOS)
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("count\n1\n");
            // Nanoseconds truncated to microseconds
            assertQuery("SELECT ts_col, ts FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("""
                            ts_col\tts
                            2022-02-25T00:00:00.123456Z\t1970-01-01T00:00:01.000000Z
                            """);
        });
    }

    @Test
    public void testTimestampNanosToMicrosGorillaDisabled() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_ts_nanos_to_micros_multi";
            execute("CREATE TABLE " + table + " (" +
                    "ts_col TIMESTAMP, " +
                    "value LONG, " +
                    "ts TIMESTAMP" +
                    ") TIMESTAMP(ts) PARTITION BY DAY WAL");

            try (QwpWebSocketSender sender = connectWs(port)) {
                // Row 1: sub-microsecond nanos get truncated
                sender.table(table)
                        .timestampColumn("ts_col", 1_645_747_200_123_456_789L, ChronoUnit.NANOS)
                        .longColumn("value", 1)
                        .at(1_000_000, ChronoUnit.MICROS);
                // Row 2: different sub-microsecond remainder
                sender.table(table)
                        .timestampColumn("ts_col", 1_645_747_200_234_567_890L, ChronoUnit.NANOS)
                        .longColumn("value", 2)
                        .at(2_000_000, ChronoUnit.MICROS);
                // Row 3: exact microsecond boundary (no truncation)
                sender.table(table)
                        .timestampColumn("ts_col", 1_645_747_200_000_000_000L, ChronoUnit.NANOS)
                        .longColumn("value", 3)
                        .at(3_000_000, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("count\n3\n");
            // Nanosecond values divided by 1000, sub-microsecond remainder truncated
            assertQuery("SELECT ts_col, value FROM " + table + " ORDER BY ts")
                    .noLeakCheck()
                    .returnsOnce("""
                            ts_col\tvalue
                            2022-02-25T00:00:00.123456Z\t1
                            2022-02-25T00:00:00.234567Z\t2
                            2022-02-25T00:00:00.000000Z\t3
                            """);
        });
    }

    @Test
    public void testTypedUuidPreservesCompletedRowAfterLocalError() throws Exception {
        runInContext((port) -> {
            String table = "schema_aware_sender_baseline";
            execute("CREATE TABLE " + table + " (id UUID, marker STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");

            UUID uuid1 = UUID.fromString("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11");
            UUID uuid2 = UUID.fromString("11111111-2222-3333-4444-555555555555");

            // WebSocket requires the interval trigger to remain enabled. Keep it
            // at its largest supported value, disable the byte
            // trigger, and set the row trigger above this pre-flush row count.
            // Thus row A remains buffered until the explicit flush below.
            try (Sender sender = connectWs(
                    port,
                    2,
                    0,
                    TimeUnit.MILLISECONDS.toNanos(Integer.MAX_VALUE - 1L)
            )) {
                sender.table(table)
                        .uuidColumn("id", uuid1.getLeastSignificantBits(), uuid1.getMostSignificantBits())
                        .stringColumn("marker", "before-error")
                        .at(1_000_000, ChronoUnit.MICROS);

                try {
                    sender.table(table)
                            .stringColumn("marker", "rolled-back")
                            .longColumn("id", 42);
                    Assert.fail("Expected schema-directed UUID/LONG rejection");
                } catch (LineSenderSchemaException e) {
                    Assert.assertEquals(LineSenderSchemaException.Reason.INVALID_VALUE, e.getReason());
                    Assert.assertTrue(e.getMessage(), e.getMessage().contains("table=" + table));
                    Assert.assertTrue(e.getMessage(), e.getMessage().contains("column=id"));
                    Assert.assertTrue(e.getMessage(), e.getMessage().contains("inputType=LONG"));
                    Assert.assertTrue(e.getMessage(), e.getMessage().contains("targetType=UUID"));
                }

                // The failed setter cancels only its partial row. This flush must still
                // publish the completed row buffered before the failure.
                long firstFsn = sender.flushAndGetSequence();
                Assert.assertTrue("First explicit flush must publish row A", firstFsn >= 0);

                sender.table(table)
                        .uuidColumn("id", uuid2.getLeastSignificantBits(), uuid2.getMostSignificantBits())
                        .at(2_000_000, ChronoUnit.MICROS);
                long secondFsn = sender.flushAndGetSequence();
                Assert.assertTrue("Second explicit flush must publish a later frame", secondFsn > firstFsn);
            }

            drainWalQueue();
            assertQuery("SELECT id, marker, ts FROM " + table + " ORDER BY ts")
                    .expectSize()
                    .timestamp("ts")
                    .noLeakCheck()
                    .returns("""
                            id\tmarker\tts
                            a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11\tbefore-error\t1970-01-01T00:00:01.000000Z
                            11111111-2222-3333-4444-555555555555\t\t1970-01-01T00:00:02.000000Z
                            """);
        });
    }

    @Test
    public void testUuid() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_uuid";

            UUID uuid1 = UUID.fromString("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11");
            UUID uuid2 = UUID.fromString("11111111-2222-3333-4444-555555555555");

            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(table)
                        .uuidColumn("u", uuid1.getLeastSignificantBits(), uuid1.getMostSignificantBits())
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.table(table)
                        .uuidColumn("u", uuid2.getLeastSignificantBits(), uuid2.getMostSignificantBits())
                        .at(2_000_000, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("count\n2\n");
            assertQuery("SELECT u, timestamp FROM " + table + " ORDER BY timestamp")
                    .noLeakCheck()
                    .returnsOnce("""
                            u\ttimestamp
                            a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11\t1970-01-01T00:00:01.000000Z
                            11111111-2222-3333-4444-555555555555\t1970-01-01T00:00:02.000000Z
                            """);
        });
    }

    @Test
    public void testWhitespaceTableNameRejected() throws Exception {
        runInContext((port) -> {
            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table("   ")
                        .longColumn("value", 42)
                        .at(1_000_000_000_000L, ChronoUnit.MICROS);
                Assert.fail("Expected LineSenderException for whitespace-only table name");
            } catch (LineSenderException e) {
                Assert.assertTrue("Error should mention illegal characters: " + e.getMessage(),
                        e.getMessage().contains("table name contains illegal characters"));
            }
        });
    }

    @Test
    public void testWriteAllTypesInOneRow() throws Exception {
        runInContext((port) -> {
            String table = "test_qwp_all_types";

            UUID uuid = UUID.fromString("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11");
            double[] arr1d = {1.0, 2.0, 3.0};
            long tsMicros = 1_645_747_200_000_000L; // 2022-02-25T00:00:00Z

            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(table)
                        .symbol("sym", "test_symbol")
                        .boolColumn("bool_col", true)
                        .shortColumn("short_col", (short) 42)
                        .intColumn("int_col", 100_000)
                        .longColumn("long_col", 1_000_000_000L)
                        .floatColumn("float_col", 2.5f)
                        .doubleColumn("double_col", 3.14)
                        .stringColumn("string_col", "hello")
                        .charColumn("char_col", 'Z')
                        .timestampColumn("ts_col", tsMicros, ChronoUnit.MICROS)
                        .uuidColumn("uuid_col", uuid.getLeastSignificantBits(), uuid.getMostSignificantBits())
                        .long256Column("long256_col", 1, 0, 0, 0)
                        .doubleArray("arr_col", arr1d)
                        .decimalColumn("decimal_col", "99.99")
                        .at(tsMicros, ChronoUnit.MICROS);
                sender.flush();
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM " + table)
                    .noLeakCheck()
                    .returnsOnce("count\n1\n");
        });
    }

    @Test
    public void testFloatingToIntegerNaNDependsOnBlockNullBitmap() throws Exception {
        runInContext(port -> {
            String[] sources = {"float", "double"};
            String[] targets = {"byte", "short", "int", "long"};
            for (String source : sources) {
                for (String target : targets) {
                    String plain = source + "_nan_plain_" + target;
                    String bitmap = source + "_nan_bitmap_" + target;
                    execute("create table " + plain + " (v " + target + ", ts timestamp) timestamp(ts) partition by day wal");
                    execute("create table " + bitmap + " (v " + target + ", ts timestamp) timestamp(ts) partition by day wal");
                    sendLegacyNaN(port, plain, source, false, target.toUpperCase(Locale.ROOT));
                    sendLegacyNaN(port, bitmap, source, true, target.toUpperCase(Locale.ROOT));
                    drainWalQueue();
                    String expected = target.equals("byte") || target.equals("short")
                            ? "v\tn\n0\tfalse\n"
                            : "v\tn\nnull\ttrue\n";
                    assertQuery("select v, v is null n from " + plain).noLeakCheck().expectSize().returns(expected);
                    assertQuery("select count() from " + bitmap).noLeakCheck().expectSize().noRandomAccess().returns("count\n0\n");
                }
            }
        });
    }

    @Test
    public void testFloatingPositiveTwoToThe63ClampsToLongMax() throws Exception {
        runInContext(port -> {
            execute("create table float_long_edge (source symbol, v long, ts timestamp) timestamp(ts) partition by day wal");
            execute("create table double_long_edge (source symbol, v long, ts timestamp) timestamp(ts) partition by day wal");
            execute("create table float_long_above (v long, ts timestamp) timestamp(ts) partition by day wal");
            execute("create table double_long_above (v long, ts timestamp) timestamp(ts) partition by day wal");
            sendLegacyFloatingLongEdges(port, "float_long_edge", true,
                    Float.floatToRawIntBits(Math.nextDown(0x1.0p63f)), Float.floatToRawIntBits(0x1.0p63f));
            sendLegacyFloatingLongEdges(port, "double_long_edge", false,
                    Double.doubleToRawLongBits(Math.nextDown(0x1.0p63)), Double.doubleToRawLongBits(0x1.0p63));
            sendLegacyFloatingLongAbove(port, "float_long_above", true,
                    Float.floatToRawIntBits(Math.nextUp(0x1.0p63f)));
            sendLegacyFloatingLongAbove(port, "double_long_above", false,
                    Double.doubleToRawLongBits(Math.nextUp(0x1.0p63)));
            drainWalQueue();
            assertQuery("select source, v from float_long_edge order by source")
                    .noLeakCheck().expectSize().returns("source\tv\nat\t9223372036854775807\nbelow\t9223371487098961920\n");
            assertQuery("select source, v from double_long_edge order by source")
                    .noLeakCheck().expectSize().returns("source\tv\nat\t9223372036854775807\nbelow\t9223372036854774784\n");
            assertQuery("select count() from float_long_above").noLeakCheck().expectSize().noRandomAccess().returns("count\n0\n");
            assertQuery("select count() from double_long_above").noLeakCheck().expectSize().noRandomAccess().returns("count\n0\n");
        });
    }

    @Test
    public void testSchemaFloatingNaNAndPositiveTwoToThe63Rules() throws Exception {
        runInContext(port -> {
            execute("create table schema_nan_public (v long, ts timestamp) timestamp(ts) partition by day wal");
            execute("create table schema_long_edge_public (marker long, v long, ts timestamp) timestamp(ts) partition by day wal");
            try (QwpWebSocketSender sender = connectWs(port, 0, 0,
                    TimeUnit.MILLISECONDS.toNanos(Integer.MAX_VALUE - 1L))) {
                sender.table("schema_nan_public").floatColumn("v", Float.NaN)
                        .at(1_000_000, ChronoUnit.MICROS);
                sender.flush();
                sender.doubleColumn("v", Double.NaN).at(1_000_001, ChronoUnit.MICROS);
                sender.at(1_000_002, ChronoUnit.MICROS);

                sender.table("schema_long_edge_public").longColumn("marker", 1).longColumn("v", 1)
                        .at(2_000_000, ChronoUnit.MICROS);
                sender.longColumn("marker", 2);
                assertSchemaError(LineSenderSchemaException.Reason.INVALID_VALUE,
                        () -> sender.floatColumn("v", 0x1.0p63f),
                        "table=schema_long_edge_public", "column=v", "inputType=FLOAT", "targetType=LONG");
                sender.longColumn("marker", 3);
                assertSchemaError(LineSenderSchemaException.Reason.INVALID_VALUE,
                        () -> sender.doubleColumn("v", 0x1.0p63),
                        "table=schema_long_edge_public", "column=v", "inputType=DOUBLE", "targetType=LONG");
                sender.longColumn("marker", 4).longColumn("v", 4)
                        .at(2_000_001, ChronoUnit.MICROS);
                sender.flush();
            }
            drainWalQueue();
            assertQuery("select v, v is null n from schema_nan_public order by ts")
                    .noLeakCheck().expectSize().returns("v\tn\nnull\ttrue\nnull\ttrue\nnull\ttrue\n");
            assertQuery("select marker, v from schema_long_edge_public order by ts")
                    .noLeakCheck().expectSize().returns("marker\tv\n1\t1\n4\t4\n");
        });
    }

    private static void assertLocalSchemaError(
            int port,
            String table,
            java.util.function.BiConsumer<QwpWebSocketSender, String> write
    ) {
        try (QwpWebSocketSender sender = connectWs(port)) {
            LineSenderSchemaException error = Assert.assertThrows(
                    LineSenderSchemaException.class,
                    () -> write.accept(sender, table));
            Assert.assertTrue("unexpected local schema error reason: " + error.getMessage(),
                    error.getReason() == LineSenderSchemaException.Reason.INVALID_VALUE
                            || error.getReason() == LineSenderSchemaException.Reason.UNSUPPORTED_FEATURE);
            Assert.assertFalse(error.isRetryable());
            Assert.assertTrue(error.getMessage(), error.getMessage().startsWith(
                    "schema row error [reason=" + error.getReason().name()));
            Assert.assertTrue(error.getMessage(), error.getMessage().contains("table=" + table));
            Assert.assertTrue(error.getMessage(), error.getMessage().contains("column=v"));
            Assert.assertTrue(error.getMessage(), error.getMessage().contains("inputType="));
            Assert.assertTrue(error.getMessage(), error.getMessage().contains("targetType="));
            Assert.assertTrue(error.getMessage(), error.getMessage().contains(", detail="));

            sender.cancelRow();
            sender.flush();
        }
    }

    private static void assertServerRejection(
            int port, String table,
            java.util.function.BiConsumer<QwpWebSocketSender, String> sendAction,
            String expectedServerMsgPart1, String expectedServerMsgPart2
    ) {
        assertServerRejection(Sender.SchemaMode.AUTO, port, table, sendAction, expectedServerMsgPart1, expectedServerMsgPart2);
    }

    private static void assertServerRejection(
            Sender.SchemaMode schemaMode,
            int port, String table,
            java.util.function.BiConsumer<QwpWebSocketSender, String> sendAction,
            String expectedServerMsgPart1, String expectedServerMsgPart2
    ) {
        // The client cannot decide server-owned constraints such as target writability.
        // These cases must reach the server and return a terminal NACK.
        CompletableFuture<SenderError> firstErrFut = new CompletableFuture<>();
        CompletableFuture<SenderError> terminalFut = new CompletableFuture<>();
        SenderErrorHandler handler = err -> {
            if (err.getAppliedPolicy() == SenderError.Policy.TERMINAL) {
                terminalFut.complete(err);
            }
            firstErrFut.complete(err);
        };
        QwpWebSocketSender sender = connectWs(port, handler, 1, schemaMode);
        SenderError.Category expectedTerminalCategory = null;
        try {
            sendAction.accept(sender, table);
            long publishedFsn;
            try {
                publishedFsn = sender.flushAndGetSequence();
            } catch (LineSenderServerException e) {
                // the I/O thread latched the terminal before
                // flushAndGetSequence()'s own error poll ran
                publishedFsn = -1;
            }

            SenderError err;
            try {
                err = firstErrFut.get(10, TimeUnit.SECONDS);
            } catch (Exception e) {
                throw new AssertionError("Did not receive a SenderError within 10s for table " + table, e);
            }
            Assert.assertSame(
                    "a reject that repeats under byte-identical replay must be a terminal"
                            + " SCHEMA_MISMATCH, not a retriable WRITE_ERROR",
                    SenderError.Category.SCHEMA_MISMATCH, err.getCategory());
            Assert.assertSame(SenderError.Policy.TERMINAL, err.getAppliedPolicy());
            SenderError.Category terminalCategory = SenderError.Category.SCHEMA_MISMATCH;
            if (publishedFsn >= 0) {
                Assert.assertTrue("error fsn span [" + err.getFromFsn() + ',' + err.getToFsn()
                                + "] should cover published " + publishedFsn,
                        publishedFsn >= err.getFromFsn() && publishedFsn <= err.getToFsn());
            }
            String msg = err.getServerMessage();
            Assert.assertTrue("Expected error containing '" + expectedServerMsgPart1 +
                            "' and '" + expectedServerMsgPart2 + "' but got: " + msg,
                    msg != null && msg.contains(expectedServerMsgPart1) && msg.contains(expectedServerMsgPart2));
            // only arm the close-time terminal assertion once the body
            // passed -- a body assertion propagating out of this try must
            // not be masked by close-path signals
            expectedTerminalCategory = terminalCategory;
        } finally {
            assertRejectionTerminalOnClose(sender, terminalFut, expectedTerminalCategory,
                    expectedServerMsgPart1, expectedServerMsgPart2);
        }
    }

    // A view row without a timestamp takes the server's time, which lies past every floor of the frozen zone by at least
    // the REFRESH LIMIT, at every replay: the frame is refused at the first strike, as a terminal SCHEMA_MISMATCH that
    // names the cause, and the view keeps its rows. A base row that moves the boundary past a client-timestamped row
    // leaves the row without a timestamp refused. The view's timestamps print with the given fraction.
    private void assertMatViewBackfillAtNowRefused(String timestampType, String fraction) throws Exception {
        runInContext((port) -> {
            createBackfillableView(timestampType);
            final long viewSeqTxn = seqTxn("v");
            assertServerTimestampRefusal(port, s -> s.table("v").symbol("sym", "a").doubleColumn("price", 4.0).atNow());
            Assert.assertEquals(viewSeqTxn, seqTxn("v"));

            // base max 14:00 puts the boundary bucket floor at 13:00, the end of the 12:00 bucket
            execute("INSERT INTO base_price VALUES ('a', 3.0, '2024-09-10T14:00')");
            drainWalAndMatViewQueues();
            try (QwpWebSocketSender sender = connectWs(port)) {
                writeManagedViewRow(sender);
                Assert.assertTrue(sender.awaitAckedFsn(sender.flushAndGetSequence(), 10_000));
            }
            assertServerTimestampRefusal(port, s -> s.table("v").symbol("sym", "a").doubleColumn("price", 4.0).atNow());
            assertViewRows("sym\tprice\tts\n"
                    + "a\t1.0\t2024-09-10T09:00:00." + fraction + "\n"
                    + "a\t2.0\t2024-09-10T12:00:00." + fraction + "\n"
                    + "a\t95.0\t2024-09-10T12:45:00." + fraction + "\n"
                    + "a\t3.0\t2024-09-10T14:00:00." + fraction + "\n");
        });
    }

    /**
     * A designated timestamp the column cannot hold is refused by the storage layer, not by the
     * QWP decoder. That refusal repeats under byte-identical replay, so the server must NACK it as
     * a terminal SCHEMA_MISMATCH like every other per-value refusal, rather than as a retriable
     * WRITE_ERROR that the client replays until its poison-frame detector gives up. The refused row
     * never lands, and the table keeps accepting rows from a later producer.
     */
    private void assertDesignatedTimestampRefusalIsTerminal(
            int port,
            String table,
            java.util.function.BiConsumer<QwpWebSocketSender, String> sendAction,
            String expectedMsgPart1,
            String expectedMsgPart2
    ) throws Exception {
        assertServerRejection(port, table, sendAction, expectedMsgPart1, expectedMsgPart2);

        try (QwpWebSocketSender sender = connectWs(port)) {
            sender.table(table).longColumn("v", 2L).at(1_000_000L, ChronoUnit.MICROS);
            sender.flush();
        }
        drainWalQueue();
        assertQuery("SELECT v FROM " + table)
                .noLeakCheck()
                .expectSize()
                .returns("v\n2\n");
    }

    private void assertLegacyBinaryRejectedAndPublicSenderRecovers(
            int port,
            String tableName,
            String targetType,
            byte[] payload
    ) throws Exception {
        WebSocketResponse response;
        try (WebSocketClient client = connectLegacyClient(port);
             QwpWebSocketEncoder encoder = new QwpWebSocketEncoder();
             QwpTableBuffer table = new QwpTableBuffer(tableName)) {
            table.getOrCreateColumn("v", io.questdb.client.cutlass.qwp.protocol.QwpConstants.TYPE_BINARY, true)
                    .addBinary(payload);
            table.nextRow();
            int length = encoder.encode(table);
            QwpMessageCursor message = new QwpMessageCursor();
            message.of(encoder.getBuffer().getBufferPtr(), length, new ObjList<>());
            Assert.assertTrue(message.hasNextTable());
            QwpTableBlockCursor wire = message.nextTable();
            Assert.assertFalse(message.hasNextTable());
            Assert.assertEquals(1, wire.getColumnCount());
            Assert.assertEquals("v", wire.getColumnDef(0).getName());
            Assert.assertEquals(QwpConstants.TYPE_BINARY, wire.getColumnDef(0).getTypeCode());
            Assert.assertTrue(wire.hasNextRow());
            wire.nextRow();
            assertBytes(payload, wire.getStringColumn(0).getUtf8Value());
            Assert.assertFalse(wire.hasNextRow());
            client.sendBinary(encoder.getBuffer().getBufferPtr(), length);
            response = receiveResponse(client);
        }
        Assert.assertEquals(WebSocketResponse.STATUS_SCHEMA_MISMATCH, response.getStatus());
        Assert.assertTrue(response.getErrorMessage(), response.getErrorMessage().contains(
                "type coercion from BINARY to " + targetType + " is not supported"));
        Assert.assertTrue(response.getErrorMessage(), response.getErrorMessage().contains("column=v"));
        drainWalQueue();
        assertQuery("select count() from " + tableName).noLeakCheck().expectSize().noRandomAccess().returns("count\n0\n");

        try (QwpWebSocketSender sender = connectWs(port)) {
            sender.table(tableName).longColumn("marker", 1);
            assertSchemaError(LineSenderSchemaException.Reason.INVALID_VALUE,
                    () -> sender.binaryColumn("v", payload),
                    "table=" + tableName, "column=v", "inputType=BINARY", "targetType=" + targetType);
            sender.longColumn("marker", 2).at(2_000_000, ChronoUnit.MICROS);
            sender.flush();
        }
        drainWalQueue();
        assertQuery("select marker from " + tableName).noLeakCheck().expectSize().returns("marker\n2\n");
    }

    private static void assertBytes(byte[] expected, Utf8Sequence actual) {
        Assert.assertNotNull(actual);
        Assert.assertEquals(expected.length, actual.size());
        for (int i = 0; i < expected.length; i++) {
            Assert.assertEquals("byte " + i, expected[i], actual.byteAt(i));
        }
    }

    private static void assertSchemaError(
            LineSenderSchemaException.Reason reason,
            Runnable action,
            String... messageParts
    ) {
        LineSenderSchemaException error = Assert.assertThrows(LineSenderSchemaException.class, action::run);
        Assert.assertEquals(reason, error.getReason());
        boolean expectedRetryable = reason == LineSenderSchemaException.Reason.SCHEMA_UNAVAILABLE
                || reason == LineSenderSchemaException.Reason.SCHEMA_CHANGED;
        Assert.assertEquals(expectedRetryable, error.isRetryable());
        for (String messagePart : messageParts) {
            Assert.assertTrue(error.getMessage(), error.getMessage().contains(messagePart));
        }
    }

    private static void assertUnsupportedGeoHash(Runnable action, String table, String inputType) {
        assertSchemaError(LineSenderSchemaException.Reason.INVALID_VALUE,
                action,
                "table=" + table, "column=v", "inputType=" + inputType, "targetType=GEOHASH");
    }

    private static void sendLegacyNaN(int port, String tableName, String source, boolean withBitmap, String target) throws Exception {
        long rawBits = source.equals("float") ? 0x7fc00000L : 0x7ff8000000000000L;
        WebSocketResponse response;
        try (WebSocketClient client = connectLegacyClient(port);
             QwpWebSocketEncoder encoder = new QwpWebSocketEncoder();
             QwpTableBuffer table = new QwpTableBuffer(tableName)) {
            byte wireType = source.equals("float") ? QwpConstants.TYPE_FLOAT : QwpConstants.TYPE_DOUBLE;
            QwpTableBuffer.ColumnBuffer value = table.getOrCreateColumn("v", wireType, withBitmap);
            if (source.equals("float")) {
                value.addFloat(Float.intBitsToFloat((int) rawBits));
            } else {
                value.addDouble(Double.longBitsToDouble(rawBits));
            }
            table.nextRow();
            if (withBitmap) {
                table.nextRow();
            }
            int length = encoder.encode(table);
            QwpTableBlockCursor wire = assertLegacyFloatingWire(encoder, length, wireType, withBitmap ? 2 : 1);
            QwpFixedWidthColumnCursor cursor = wire.getFixedWidthColumn(0);
            Assert.assertEquals(withBitmap, cursor.getNullBitmapAddress() != 0);
            if (withBitmap) {
                Assert.assertEquals(2, Unsafe.getByte(cursor.getNullBitmapAddress()) & 0xff);
            }
            Assert.assertEquals(1, cursor.getValueCount());
            Assert.assertTrue(wire.hasNextRow());
            wire.nextRow();
            Assert.assertEquals(!withBitmap, wire.isColumnNull(0));
            if (source.equals("float")) {
                Assert.assertEquals((int) rawBits, Unsafe.getInt(cursor.getValuesAddress()));
            } else {
                Assert.assertEquals(rawBits, Unsafe.getLong(cursor.getValuesAddress()));
            }
            if (withBitmap) {
                Assert.assertTrue(wire.hasNextRow());
                wire.nextRow();
                Assert.assertTrue(wire.isColumnNull(0));
            }
            Assert.assertFalse(wire.hasNextRow());
            client.sendBinary(encoder.getBuffer().getBufferPtr(), length);
            response = receiveResponse(client);
        }
        if (withBitmap) {
            Assert.assertEquals(WebSocketResponse.STATUS_SCHEMA_MISMATCH, response.getStatus());
            Assert.assertTrue(response.getErrorMessage(), response.getErrorMessage().contains("double value NaN loses precision"));
            Assert.assertTrue(response.getErrorMessage(), response.getErrorMessage().contains(target));
            Assert.assertTrue(response.getErrorMessage(), response.getErrorMessage().contains("column=v"));
        } else {
            Assert.assertTrue(response.getErrorMessage(), response.isSuccess());
        }
    }

    private static void sendLegacyFloatingLongEdges(
            int port, String tableName, boolean floatSource, long belowBits, long atBits
    ) throws Exception {
        try (WebSocketClient client = connectLegacyClient(port);
             QwpWebSocketEncoder encoder = new QwpWebSocketEncoder();
             QwpTableBuffer table = new QwpTableBuffer(tableName)) {
            QwpTableBuffer.ColumnBuffer source = table.getOrCreateColumn("source", QwpConstants.TYPE_VARCHAR, true);
            QwpTableBuffer.ColumnBuffer value = table.getOrCreateColumn("v",
                    floatSource ? QwpConstants.TYPE_FLOAT : QwpConstants.TYPE_DOUBLE, false);
            source.addString("below");
            if (floatSource) value.addFloat(Float.intBitsToFloat((int) belowBits));
            else value.addDouble(Double.longBitsToDouble(belowBits));
            table.nextRow();
            source.addString("at");
            if (floatSource) value.addFloat(Float.intBitsToFloat((int) atBits));
            else value.addDouble(Double.longBitsToDouble(atBits));
            table.nextRow();
            int length = encoder.encode(table);
            QwpTableBlockCursor wire = assertLegacyFloatingWire(encoder, length,
                    floatSource ? QwpConstants.TYPE_FLOAT : QwpConstants.TYPE_DOUBLE, 2, 1);
            QwpFixedWidthColumnCursor raw = wire.getFixedWidthColumn(1);
            Assert.assertEquals(0, raw.getNullBitmapAddress());
            Assert.assertEquals(2, raw.getValueCount());
            Assert.assertTrue(wire.hasNextRow());
            wire.nextRow();
            assertBytes(new byte[]{'b', 'e', 'l', 'o', 'w'}, wire.getStringColumn(0).getUtf8Value());
            if (floatSource) Assert.assertEquals((int) belowBits, Unsafe.getInt(raw.getValuesAddress()));
            else Assert.assertEquals(belowBits, Unsafe.getLong(raw.getValuesAddress()));
            Assert.assertTrue(wire.hasNextRow());
            wire.nextRow();
            assertBytes(new byte[]{'a', 't'}, wire.getStringColumn(0).getUtf8Value());
            if (floatSource) Assert.assertEquals((int) atBits, Unsafe.getInt(raw.getValuesAddress() + Float.BYTES));
            else Assert.assertEquals(atBits, Unsafe.getLong(raw.getValuesAddress() + Double.BYTES));
            Assert.assertFalse(wire.hasNextRow());
            client.sendBinary(encoder.getBuffer().getBufferPtr(), length);
            WebSocketResponse response = receiveResponse(client);
            Assert.assertTrue(response.getErrorMessage(), response.isSuccess());
        }
    }

    private static void sendLegacyFloatingLongAbove(int port, String tableName, boolean floatSource, long bits) throws Exception {
        WebSocketResponse response;
        try (WebSocketClient client = connectLegacyClient(port);
             QwpWebSocketEncoder encoder = new QwpWebSocketEncoder();
             QwpTableBuffer table = new QwpTableBuffer(tableName)) {
            byte wireType = floatSource ? QwpConstants.TYPE_FLOAT : QwpConstants.TYPE_DOUBLE;
            QwpTableBuffer.ColumnBuffer value = table.getOrCreateColumn("v", wireType, false);
            if (floatSource) value.addFloat(Float.intBitsToFloat((int) bits));
            else value.addDouble(Double.longBitsToDouble(bits));
            table.nextRow();
            int length = encoder.encode(table);
            QwpTableBlockCursor wire = assertLegacyFloatingWire(encoder, length, wireType, 1);
            QwpFixedWidthColumnCursor cursor = wire.getFixedWidthColumn(0);
            Assert.assertEquals(0, cursor.getNullBitmapAddress());
            Assert.assertEquals(1, cursor.getValueCount());
            Assert.assertTrue(wire.hasNextRow());
            wire.nextRow();
            if (floatSource) Assert.assertEquals((int) bits, Unsafe.getInt(cursor.getValuesAddress()));
            else Assert.assertEquals(bits, Unsafe.getLong(cursor.getValuesAddress()));
            Assert.assertFalse(wire.hasNextRow());
            client.sendBinary(encoder.getBuffer().getBufferPtr(), length);
            response = receiveResponse(client);
        }
        Assert.assertEquals(WebSocketResponse.STATUS_SCHEMA_MISMATCH, response.getStatus());
        Assert.assertTrue(response.getErrorMessage(), response.getErrorMessage().contains("loses precision when converted to LONG"));
        Assert.assertTrue(response.getErrorMessage(), response.getErrorMessage().contains("LONG"));
        Assert.assertTrue(response.getErrorMessage(), response.getErrorMessage().contains("column=v"));
    }

    private static QwpTableBlockCursor assertLegacyFloatingWire(
            QwpWebSocketEncoder encoder, int length, byte valueType, int rowCount, int valueColumnIndex
    ) throws Exception {
        QwpMessageCursor message = new QwpMessageCursor();
        message.of(encoder.getBuffer().getBufferPtr(), length, new ObjList<>());
        Assert.assertTrue(message.hasNextTable());
        QwpTableBlockCursor wire = message.nextTable();
        Assert.assertFalse(message.hasNextTable());
        Assert.assertEquals(valueColumnIndex + 1, wire.getColumnCount());
        Assert.assertEquals(rowCount, wire.getRowCount());
        if (valueColumnIndex == 1) {
            Assert.assertEquals("source", wire.getColumnDef(0).getName());
            Assert.assertEquals(QwpConstants.TYPE_VARCHAR, wire.getColumnDef(0).getTypeCode());
        }
        Assert.assertEquals("v", wire.getColumnDef(valueColumnIndex).getName());
        Assert.assertEquals(valueType, wire.getColumnDef(valueColumnIndex).getTypeCode());
        QwpFixedWidthColumnCursor value = wire.getFixedWidthColumn(valueColumnIndex);
        Assert.assertEquals(valueType == QwpConstants.TYPE_FLOAT ? Float.BYTES : Double.BYTES, value.getValueSize());
        return wire;
    }

    private static QwpTableBlockCursor assertLegacyFloatingWire(
            QwpWebSocketEncoder encoder, int length, byte valueType, int rowCount
    ) throws Exception {
        return assertLegacyFloatingWire(encoder, length, valueType, rowCount, 0);
    }

    private void assertDuplicateDesignatedTimestampRejected(String table, boolean isUnnamedColumnFirst) throws Exception {
        runInContext(port -> {
            execute("CREATE TABLE " + table + " (v LONG, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY WAL");
            long timestampNanos = 1_645_747_200_000_000_000L;

            // The legacy contract ships both columns, and the server refuses the frame.
            assertServerRejection(
                    Sender.SchemaMode.OFF,
                    port,
                    table,
                    (sender, tableName) -> {
                        if (isUnnamedColumnFirst) {
                            sender.table(tableName)
                                    .longColumn("v", 1L)
                                    .at(timestampNanos, ChronoUnit.NANOS);
                        }
                        sender.table(tableName)
                                .longColumn("v", 2L)
                                .timestampColumn("ts", timestampNanos + 1, ChronoUnit.NANOS)
                                .at(timestampNanos + 1, ChronoUnit.NANOS);
                    },
                    "multiple QWP columns resolve to the same table column",
                    "column=ts"
            );

            drainWalQueue();
            assertQuery("SELECT count() FROM " + table)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n0\n");

            try (QwpWebSocketSender sender = connectWs(port)) {
                sender.table(table)
                        .longColumn("v", 3L)
                        .timestampColumn("ts", timestampNanos + 2, ChronoUnit.NANOS)
                        .atNow();
                sender.flush();
            }
            drainWalQueue();
            assertQuery("SELECT v, ts FROM " + table)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("v\tts\n3\t2022-02-25T00:00:00.000000002Z\n");
        });
    }

    private void assertManagedZoneRowRefusedWithOtherTables(boolean isViewFirst) throws Exception {
        runInContext((port) -> {
            // One flush writes rows of two plain tables and a managed-zone view row. The frame is refused before any
            // of its tables commits, as a write error the sender retries, so a replay cannot commit them twice: the
            // plain tables get no row. A sender that takes one strike escalates the refusal to the poisoned-frame
            // terminal. The view and the plain tables take a new sender's rows.
            createBackfillableView("TIMESTAMP");
            final long tSeqTxn = seqTxn("t");
            final long t2SeqTxn = seqTxn("t2");
            final long viewSeqTxn = seqTxn("v");
            final long rowTs = parseFloorPartialTimestamp("2024-09-10T00:00");
            final CopyOnWriteArrayList<SenderError> errors = new CopyOnWriteArrayList<>();
            final CompletableFuture<SenderError> terminalFut = new CompletableFuture<>();
            final QwpWebSocketSender sender = connectWs(port, err -> {
                errors.add(err);
                if (err.getAppliedPolicy() == SenderError.Policy.TERMINAL) {
                    terminalFut.complete(err);
                }
            }, 1);
            SenderError.Category expectedTerminalCategory = null;
            try {
                if (isViewFirst) {
                    writeManagedViewRow(sender);
                }
                sender.table("t").longColumn("x", 1).at(rowTs, ChronoUnit.MICROS);
                sender.table("t2").longColumn("x", 1).at(rowTs, ChronoUnit.MICROS);
                if (!isViewFirst) {
                    writeManagedViewRow(sender);
                }
                long publishedFsn;
                try {
                    publishedFsn = sender.flushAndGetSequence();
                } catch (LineSenderServerException e) {
                    // the I/O thread latched the terminal before the flush's own error poll ran
                    publishedFsn = -1;
                }
                final SenderError terminal;
                try {
                    terminal = terminalFut.get(60, TimeUnit.SECONDS);
                } catch (Exception e) {
                    throw new AssertionError("the managed-zone row must be refused", e);
                }
                Assert.assertEquals("the refusal, then the terminal: " + errors, 2, errors.size());
                final SenderError refusal = errors.get(0);
                Assert.assertSame(SenderError.Category.WRITE_ERROR, refusal.getCategory());
                Assert.assertSame(SenderError.Policy.RETRIABLE, refusal.getAppliedPolicy());
                Assert.assertEquals(MANAGED_ZONE_MESSAGE, refusal.getServerMessage());
                if (publishedFsn >= 0) {
                    Assert.assertTrue("error fsn span [" + refusal.getFromFsn() + ',' + refusal.getToFsn() + "] should cover " + publishedFsn,
                            refusal.getFromFsn() <= publishedFsn && refusal.getToFsn() >= publishedFsn);
                }
                Assert.assertSame(SenderError.Category.PROTOCOL_VIOLATION, terminal.getCategory());
                Assert.assertEquals(poisonedFrameMessage(refusal.getFromFsn(), 1, MANAGED_ZONE_MESSAGE), terminal.getServerMessage());
                expectedTerminalCategory = SenderError.Category.PROTOCOL_VIOLATION;
            } finally {
                assertRejectionTerminalOnClose(sender, terminalFut, expectedTerminalCategory, MANAGED_ZONE_MESSAGE);
            }
            Assert.assertEquals(tSeqTxn, seqTxn("t"));
            Assert.assertEquals(t2SeqTxn, seqTxn("t2"));
            Assert.assertEquals(viewSeqTxn, seqTxn("v"));

            try (QwpWebSocketSender next = connectWs(port)) {
                next.table("v").symbol("sym", "a").doubleColumn("price", 7.0).at(parseFloorPartialTimestamp("2024-09-10T08:00"), ChronoUnit.MICROS);
                next.table("t").longColumn("x", 2).at(rowTs, ChronoUnit.MICROS);
                Assert.assertTrue(next.awaitAckedFsn(next.flushAndGetSequence(), 10_000));
            }
            drainWalAndMatViewQueues();
            assertQuery("SELECT x FROM t").noLeakCheck().expectSize().returns("x\n2\n");
            assertQuery("SELECT count() FROM t2").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
            assertViewRows("""
                    sym\tprice\tts
                    a\t7.0\t2024-09-10T08:00:00.000000Z
                    a\t1.0\t2024-09-10T09:00:00.000000Z
                    a\t2.0\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    // ALTER ... SET REFRESH LIMIT returns once the view's WAL holds the ALTER, and the limit takes effect only when the
    // WAL applies it. A frozen-zone row written in between is refused with a status the sender, with its default policy
    // and in store-and-forward mode when sfDir is set, retries on its own: the replay lands the row once the ALTER
    // applied. No error halts the sender. A nanosecond view takes the row at nanos.
    private void assertPendingLimitRefusalLandsOnReplay(int port, String timestampType, String sfDir) throws Exception {
        createViewWithoutLimit(timestampType);
        execute("ALTER MATERIALIZED VIEW v SET REFRESH LIMIT 1 HOUR");
        final TableToken viewToken = engine.verifyTableName("v");
        Assert.assertFalse(engine.isBackfillableMatView(viewToken));
        final long viewSeqTxn = seqTxn("v");
        final boolean isNanos = "TIMESTAMP_NS".equals(timestampType);
        final CopyOnWriteArrayList<SenderError> errors = new CopyOnWriteArrayList<>();
        final CompletableFuture<SenderError> firstErrorFut = new CompletableFuture<>();
        final Sender.LineSenderBuilder builder = Sender.builder(Sender.Transport.WEBSOCKET)
                .address("localhost:" + port)
                .errorHandler(err -> {
                    errors.add(err);
                    firstErrorFut.complete(err);
                });
        if (sfDir != null) {
            builder.storeAndForwardDir(sfDir);
        }
        try (QwpWebSocketSender sender = (QwpWebSocketSender) builder.build()) {
            final long frozenTs = parseFloorPartialTimestamp("2024-09-10T08:00");
            if (isNanos) {
                sender.table("v").symbol("sym", "b").doubleColumn("price", 7.0).at(frozenTs * 1_000L, ChronoUnit.NANOS);
            } else {
                sender.table("v").symbol("sym", "b").doubleColumn("price", 7.0).at(frozenTs, ChronoUnit.MICROS);
            }
            final long fsn = sender.flushAndGetSequence();
            final SenderError refusal = firstErrorFut.get(10, TimeUnit.SECONDS);
            Assert.assertSame(SenderError.Category.WRITE_ERROR, refusal.getCategory());
            Assert.assertSame(SenderError.Policy.RETRIABLE, refusal.getAppliedPolicy());
            Assert.assertEquals(PENDING_LIMIT_MESSAGE, refusal.getServerMessage());
            Assert.assertEquals(viewSeqTxn, seqTxn("v"));
            drainWalAndMatViewQueues();
            Assert.assertTrue(engine.isBackfillableMatView(viewToken));
            Assert.assertTrue("the replay must land", sender.awaitAckedFsn(fsn, 30_000));
        }
        assertRetriablePendingLimitRefusals(errors);
        final String fraction = isNanos ? "000000000Z" : "000000Z";
        assertViewRows("sym\tprice\tts\n"
                + "b\t7.0\t2024-09-10T08:00:00." + fraction + "\n"
                + "a\t1.0\t2024-09-10T09:00:00." + fraction + "\n"
                + "a\t2.0\t2024-09-10T12:00:00." + fraction + "\n");
    }

    // Flushes a frozen-zone row into view v from a sender that halts at the first strike: the view has no REFRESH LIMIT
    // and gains none without a DDL, so the server refuses the row as a terminal SCHEMA_MISMATCH at the first strike,
    // and the row does not land.
    private static void assertPermanentViewRefusal(int port) {
        final long viewSeqTxn = seqTxn("v");
        final CopyOnWriteArrayList<SenderError> errors = new CopyOnWriteArrayList<>();
        final CompletableFuture<SenderError> terminalFut = new CompletableFuture<>();
        final QwpWebSocketSender sender = connectWs(port, err -> {
            errors.add(err);
            if (err.getAppliedPolicy() == SenderError.Policy.TERMINAL) {
                terminalFut.complete(err);
            }
        }, 1);
        SenderError.Category expectedTerminalCategory = null;
        try {
            sender.table("v").symbol("sym", "b").doubleColumn("price", 7.0).at(parseFloorPartialTimestamp("2024-09-10T08:00"), ChronoUnit.MICROS);
            try {
                sender.flush();
            } catch (LineSenderServerException e) {
                // the I/O thread latched the terminal before the flush's own error poll ran
            }
            final SenderError terminal;
            try {
                terminal = terminalFut.get(10, TimeUnit.SECONDS);
            } catch (Exception e) {
                throw new AssertionError("the view row must be refused: " + errors, e);
            }
            Assert.assertEquals("the first error is the terminal one: " + errors, 1, errors.size());
            Assert.assertSame(SenderError.Category.SCHEMA_MISMATCH, terminal.getCategory());
            Assert.assertSame(SenderError.Policy.TERMINAL, terminal.getAppliedPolicy());
            Assert.assertEquals(VIEW_GATE_MESSAGE, terminal.getServerMessage());
            expectedTerminalCategory = SenderError.Category.SCHEMA_MISMATCH;
        } finally {
            assertRejectionTerminalOnClose(sender, terminalFut, expectedTerminalCategory, VIEW_GATE_MESSAGE);
        }
        Assert.assertEquals(viewSeqTxn, seqTxn("v"));
    }

    // Every error the sender saw is the refusal of a write into a view whose REFRESH LIMIT waits in the view's WAL,
    // which the sender retries.
    private static void assertRetriablePendingLimitRefusals(CopyOnWriteArrayList<SenderError> errors) {
        Assert.assertFalse(errors.isEmpty());
        for (int i = 0, n = errors.size(); i < n; i++) {
            final SenderError error = errors.get(i);
            Assert.assertSame("errors: " + errors, SenderError.Category.WRITE_ERROR, error.getCategory());
            Assert.assertSame("errors: " + errors, SenderError.Policy.RETRIABLE, error.getAppliedPolicy());
            Assert.assertEquals(PENDING_LIMIT_MESSAGE, error.getServerMessage());
        }
    }

    // Flushes the rows the action writes from a sender that halts at the first strike: the server refuses them with
    // a refusal that a later replay can pass, a RETRIABLE WRITE_ERROR, and the sender, with no replay left, escalates it
    // to the poisoned-frame terminal, a PROTOCOL_VIOLATION that embeds the server's text. The handler sees the refusal,
    // with its exact text, then the terminal.
    private static void assertRetriableRefusal(
            int port,
            String table,
            java.util.function.BiConsumer<QwpWebSocketSender, String> sendAction,
            String expectedMessage
    ) {
        final CopyOnWriteArrayList<SenderError> errors = new CopyOnWriteArrayList<>();
        final CompletableFuture<SenderError> terminalFut = new CompletableFuture<>();
        final QwpWebSocketSender sender = connectWs(port, err -> {
            errors.add(err);
            if (err.getAppliedPolicy() == SenderError.Policy.TERMINAL) {
                terminalFut.complete(err);
            }
        }, 1);
        SenderError.Category expectedTerminalCategory = null;
        try {
            sendAction.accept(sender, table);
            long publishedFsn;
            try {
                publishedFsn = sender.flushAndGetSequence();
            } catch (LineSenderServerException e) {
                // the I/O thread latched the terminal before the flush's own error poll ran
                publishedFsn = -1;
            }
            final SenderError terminal;
            try {
                terminal = terminalFut.get(10, TimeUnit.SECONDS);
            } catch (Exception e) {
                throw new AssertionError("the refusal must end in the poisoned-frame terminal [table=" + table + ", errors=" + errors + ']', e);
            }
            Assert.assertEquals("the refusal, then the terminal: " + errors, 2, errors.size());
            final SenderError refusal = errors.get(0);
            Assert.assertSame(SenderError.Category.WRITE_ERROR, refusal.getCategory());
            Assert.assertSame(SenderError.Policy.RETRIABLE, refusal.getAppliedPolicy());
            Assert.assertEquals(expectedMessage, refusal.getServerMessage());
            if (publishedFsn >= 0) {
                Assert.assertTrue("error fsn span [" + refusal.getFromFsn() + ',' + refusal.getToFsn()
                                + "] should cover published " + publishedFsn,
                        publishedFsn >= refusal.getFromFsn() && publishedFsn <= refusal.getToFsn());
            }
            Assert.assertSame(terminal, errors.get(1));
            Assert.assertSame(SenderError.Category.PROTOCOL_VIOLATION, terminal.getCategory());
            Assert.assertEquals(poisonedFrameMessage(refusal.getFromFsn(), 1, expectedMessage), terminal.getServerMessage());
            expectedTerminalCategory = SenderError.Category.PROTOCOL_VIOLATION;
        } finally {
            assertRejectionTerminalOnClose(sender, terminalFut, expectedTerminalCategory, expectedMessage);
        }
    }

    // Flushes the view rows the action writes, one or more of them without a timestamp, from a sender that halts at the
    // first strike: a row without a timestamp takes the server's time, past the frozen zone at every replay, so the
    // frame is refused at the first strike as a terminal SCHEMA_MISMATCH that names the cause.
    private static void assertServerTimestampRefusal(int port, java.util.function.Consumer<QwpWebSocketSender> sendAction) {
        final CopyOnWriteArrayList<SenderError> errors = new CopyOnWriteArrayList<>();
        final CompletableFuture<SenderError> terminalFut = new CompletableFuture<>();
        final QwpWebSocketSender sender = connectWs(port, err -> {
            errors.add(err);
            if (err.getAppliedPolicy() == SenderError.Policy.TERMINAL) {
                terminalFut.complete(err);
            }
        }, 1);
        SenderError.Category expectedTerminalCategory = null;
        try {
            sendAction.accept(sender);
            try {
                sender.flush();
            } catch (LineSenderServerException e) {
                // the I/O thread latched the terminal before the flush's own error poll ran
            }
            final SenderError terminal;
            try {
                terminal = terminalFut.get(10, TimeUnit.SECONDS);
            } catch (Exception e) {
                throw new AssertionError("the view row without a timestamp must be refused: " + errors, e);
            }
            Assert.assertEquals("the first error is the terminal one: " + errors, 1, errors.size());
            Assert.assertSame(SenderError.Category.SCHEMA_MISMATCH, terminal.getCategory());
            Assert.assertSame(SenderError.Policy.TERMINAL, terminal.getAppliedPolicy());
            Assert.assertEquals(SERVER_TIMESTAMP_MESSAGE, terminal.getServerMessage());
            expectedTerminalCategory = SenderError.Category.SCHEMA_MISMATCH;
        } finally {
            assertRejectionTerminalOnClose(sender, terminalFut, expectedTerminalCategory, SERVER_TIMESTAMP_MESSAGE);
        }
    }

    // A managed-zone row is refused until a refresh moves the boundary past it: the sender, with its default policy and
    // in store-and-forward mode when sfDir is set, replays the frame on its own, and the replay lands the row once. No
    // error halts the sender.
    private void assertRefusalLiftedByRefreshLandsOnReplay(int port, String sfDir) throws Exception {
        createBackfillableView("TIMESTAMP");
        final CopyOnWriteArrayList<SenderError> errors = new CopyOnWriteArrayList<>();
        final CompletableFuture<SenderError> firstErrorFut = new CompletableFuture<>();
        final Sender.LineSenderBuilder builder = Sender.builder(Sender.Transport.WEBSOCKET)
                .address("localhost:" + port)
                .errorHandler(err -> {
                    errors.add(err);
                    firstErrorFut.complete(err);
                });
        if (sfDir != null) {
            builder.storeAndForwardDir(sfDir);
        }
        try (QwpWebSocketSender sender = (QwpWebSocketSender) builder.build()) {
            writeManagedViewRow(sender);
            final long fsn = sender.flushAndGetSequence();
            final SenderError refusal = firstErrorFut.get(10, TimeUnit.SECONDS);
            Assert.assertSame(SenderError.Category.WRITE_ERROR, refusal.getCategory());
            Assert.assertSame(SenderError.Policy.RETRIABLE, refusal.getAppliedPolicy());
            Assert.assertEquals(MANAGED_ZONE_MESSAGE, refusal.getServerMessage());
            // base max 14:00 puts the boundary bucket floor at 13:00, the end of the row's bucket
            execute("INSERT INTO base_price VALUES ('a', 3.0, '2024-09-10T14:00')");
            drainWalAndMatViewQueues();
            Assert.assertTrue("the replay must land", sender.awaitAckedFsn(fsn, 30_000));
        }
        for (int i = 0, n = errors.size(); i < n; i++) {
            final SenderError error = errors.get(i);
            Assert.assertSame("errors: " + errors, SenderError.Policy.RETRIABLE, error.getAppliedPolicy());
            Assert.assertEquals(MANAGED_ZONE_MESSAGE, error.getServerMessage());
        }
        // the replay lands once, before or after the refresh of the 14:00 bucket commits
        assertViewRows("""
                sym\tprice\tts
                a\t1.0\t2024-09-10T09:00:00.000000Z
                a\t2.0\t2024-09-10T12:00:00.000000Z
                a\t95.0\t2024-09-10T12:45:00.000000Z
                a\t3.0\t2024-09-10T14:00:00.000000Z
                """);
    }

    private static void assertThrowsContains(Runnable action, String expectedMsgPart) {
        try {
            action.run();
            Assert.fail("Expected LineSenderException containing '" + expectedMsgPart + "'");
        } catch (LineSenderException e) {
            String msg = e.getMessage();
            Assert.assertTrue("Expected LineSenderException containing '" + expectedMsgPart
                    + "' but got: " + msg, msg != null && msg.contains(expectedMsgPart));
        }
    }

    private void assertViewRows(String expected) throws Exception {
        drainWalAndMatViewQueues();
        assertQuery("v").noLeakCheck().timestamp("ts").expectSize().returns(expected);
    }

    @SuppressWarnings("unchecked")
    private static <T> T buildNestedArray(ArrayDataType dataType, int[] shape, int currentDim, int[] indices) {
        if (currentDim == shape.length - 1) {
            Object arr = dataType.createArray(shape[currentDim]);
            for (int i = 0; i < Array.getLength(arr); i++) {
                indices[currentDim] = i;
                dataType.setElement(arr, i, indices);
            }
            return (T) arr;
        } else {
            Class<?> componentType = dataType.getComponentType(shape.length - currentDim - 1);
            Object arr = Array.newInstance(componentType, shape[currentDim]);
            for (int i = 0; i < shape[currentDim]; i++) {
                indices[currentDim] = i;
                Object subArr = buildNestedArray(dataType, shape, currentDim + 1, indices);
                Array.set(arr, i, subArr);
            }
            return (T) arr;
        }
    }

    // A WAL base table with rows at 09:10 and 12:00 on 2024-09-10 and a view v of its 1h buckets with REFRESH LIMIT
    // 1 HOUR: base max 12:00 puts the boundary bucket floor at 11:00. Plain WAL tables t and t2 take other rows.
    private static void createBackfillableView(String timestampType) throws Exception {
        execute("CREATE TABLE base_price (sym SYMBOL, price DOUBLE, ts " + timestampType + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("INSERT INTO base_price VALUES ('a', 1.0, '2024-09-10T09:10'), ('a', 2.0, '2024-09-10T12:00')");
        execute("CREATE MATERIALIZED VIEW v AS (SELECT sym, last(price) price, ts FROM base_price SAMPLE BY 1h)");
        drainWalAndMatViewQueues();
        execute("ALTER MATERIALIZED VIEW v SET REFRESH LIMIT 1 HOUR");
        execute("CREATE TABLE t (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("CREATE TABLE t2 (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        drainWalAndMatViewQueues();
        Assert.assertTrue(engine.isBackfillableMatView(engine.verifyTableName("v")));
    }

    // A WAL base table with rows at 09:10 and 12:00 on 2024-09-10 and a view v of its 1h buckets without REFRESH
    // LIMIT: once a limit of 1 HOUR applies, base max 12:00 puts the boundary bucket floor at 11:00. A plain WAL table t
    // takes other rows.
    private static void createViewWithoutLimit(String timestampType) throws Exception {
        execute("CREATE TABLE base_price (sym SYMBOL, price DOUBLE, ts " + timestampType + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("INSERT INTO base_price VALUES ('a', 1.0, '2024-09-10T09:10'), ('a', 2.0, '2024-09-10T12:00')");
        execute("CREATE MATERIALIZED VIEW v AS (SELECT sym, last(price) price, ts FROM base_price SAMPLE BY 1h)");
        execute("CREATE TABLE t (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        drainWalAndMatViewQueues();
        final TableToken viewToken = engine.verifyTableName("v");
        Assert.assertFalse(engine.isBackfillableMatView(viewToken));
        Assert.assertFalse(engine.isMatViewBackfillOpening(viewToken));
    }

    // The poisoned-frame terminal of a frame that the server refused, as a WRITE_ERROR with the given text, the given
    // number of consecutive times.
    private static String poisonedFrameMessage(long fsn, int strikes, String serverMessage) {
        return "frame at fsn=" + fsn + " rejected " + strikes + " consecutive times with no acceptance at or beyond it"
                + " -- poisoned frame, replay cannot succeed (last: server NACK status=0x9 (WRITE_ERROR): " + serverMessage + ')';
    }

    private static long seqTxn(String tableName) {
        return engine.getTableSequencerAPI().lastTxn(engine.verifyTableName(tableName));
    }

    private static void writeManagedViewRow(QwpWebSocketSender sender) {
        sender.table("v").symbol("sym", "a").doubleColumn("price", 95.0).at(parseFloorPartialTimestamp("2024-09-10T12:45"), ChronoUnit.MICROS);
    }

    private enum ArrayDataType {
        DOUBLE(double.class) {
            @Override
            public Object createArray(int length) {
                return new double[length];
            }

            @Override
            public void setElement(Object array, int index, int[] indices) {
                double[] arr = (double[]) array;
                double product = 1.0;
                for (int idx : indices) {
                    product *= (idx + 1);
                }
                arr[index] = product;
            }
        },
        LONG(long.class) {
            @Override
            public Object createArray(int length) {
                return new long[length];
            }

            @Override
            public void setElement(Object array, int index, int[] indices) {
                long[] arr = (long[]) array;
                long product = 1L;
                for (int idx : indices) {
                    product *= (idx + 1);
                }
                arr[index] = product;
            }
        };

        private final Class<?> baseType;
        private final Class<?>[] componentTypes = new Class<?>[17];

        ArrayDataType(Class<?> baseType) {
            this.baseType = baseType;
            initComponentTypes();
        }

        public abstract Object createArray(int length);

        public Class<?> getComponentType(int dimsRemaining) {
            if (dimsRemaining < 0 || dimsRemaining > 16) {
                throw new RuntimeException("Array dimension too large");
            }
            return componentTypes[dimsRemaining];
        }

        public abstract void setElement(Object array, int index, int[] indices);

        private void initComponentTypes() {
            componentTypes[0] = baseType;
            for (int dim = 1; dim <= 16; dim++) {
                componentTypes[dim] = Array.newInstance(componentTypes[dim - 1], 0).getClass();
            }
        }
    }
}
