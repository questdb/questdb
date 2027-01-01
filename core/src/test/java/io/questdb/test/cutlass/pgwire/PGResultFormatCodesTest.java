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

package io.questdb.test.cutlass.pgwire;

import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.NoRandomAccessRecordCursor;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cutlass.pgwire.PGMessageProcessingException;
import io.questdb.cutlass.pgwire.PGPipelineEntry;
import io.questdb.cutlass.pgwire.TypesAndSelect;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.EmptyTableRecordCursorFactory;
import io.questdb.griffin.engine.functions.CursorFunction;
import io.questdb.griffin.engine.functions.catalogue.AbstractEmptyCatalogueFunctionFactory;
import io.questdb.std.BinarySequence;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.ObjList;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.LogCapture;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Drives the extended query protocol over a raw socket so the test can choose the result format
 * codes per column and validate DataRow framing byte for byte. pgjdbc does send per-column codes,
 * but PGStream.receiveTupleV3() reads each field by its own length prefix and never reconciles it
 * against the DataRow length, so the driver cannot observe a mis-declared row at all.
 */
public class PGResultFormatCodesTest extends BasePGTest {

    private static final int DATA_ROW_HEADER_SIZE = Byte.BYTES + Integer.BYTES + Short.BYTES;
    private static final short FORMAT_BINARY = RawPGClient.FORMAT_BINARY;
    private static final short FORMAT_TEXT = RawPGClient.FORMAT_TEXT;
    private static final int MAX_MESSAGE_LEN = 1 << 20;
    private static final int PG_OID_INT8_ARRAY = RawPGClient.PG_OID_INT8_ARRAY;
    private static final int PG_OID_VARCHAR_ARRAY = RawPGClient.PG_OID_VARCHAR_ARRAY;
    private static final int SOCKET_TIMEOUT_MS = 10_000;

    @BeforeClass
    public static void setUpStatic() throws Exception {
        // LONG arrays cannot be constructed through checked SQL paths. Register an empty test
        // cursor with unchecked LONG-array metadata so pgwire's result-type rejection is exercised
        // before any cursor or ArrayView access can mask it.
        AbstractCairoTest.engineFactory = conf -> new CairoEngine(conf) {
            @Override
            public Iterable<FunctionFactory> getFunctionFactories() {
                final ArrayList<FunctionFactory> factories = new ArrayList<>();
                super.getFunctionFactories().forEach(factories::add);

                factories.add(new AbstractEmptyCatalogueFunctionFactory(
                        "test_long_array_result()",
                        newLongArrayMetadata()
                ) {
                });
                factories.add(new PartialErrorRowFunctionFactory());
                return factories;
            }
        };
        AbstractCairoTest.setUpStatic();
    }

    @Before
    public void setUp() {
        super.setUp();
        // Pad widths below are chosen against this, and the two sizes mean different things:
        //   400  - the row fits alone but two do not, so a row STRADDLES the buffer. That drives
        //          outRecord() down the "predict the tail size and patch the length prefix" path,
        //          which is where DataRow framing goes wrong.
        //   4000 - the row does not fit even in an empty buffer, so outRecord() gives up and calls
        //          estimateRecordSize() to name a required size. That is the only way to reach
        //          estimateColumnTxtSize().
        // Watch out when asserting the reported requiredSize: PGConnectionContext floors it at
        // 2 * sendBufferSize, so a row needing less than 2048 bytes proves nothing about the
        // estimate - the floor answers instead.
        sendBufferSize = 1024;
    }

    @Test
    public void testArrayWithNullElementsDeclaresCorrectRowLength() throws Exception {
        // A NULL element renders as the 4-byte "NULL" literal instead of a up-to-24-byte double
        // literal, which moves both the patched DataRow length and the size estimate.
        assertWithPgServerExtendedBinaryOnly((connection, binary, mode, port) -> {
            execute("""
                    CREATE TABLE nulls AS (
                      SELECT rnd_str(400, 400, 0) AS pad,
                             rnd_double_array(1, 2, 0, 6) AS a1
                      FROM long_sequence(20))""");

            final String sql = "SELECT pad, a1 FROM nulls";
            try (RawPGClient client = newRawClient(port)) {
                ObjList<ObjList<String>> reference = client.query(sql, formats(1, FORMAT_TEXT));
                ObjList<ObjList<String>> perColumn = client.query(sql, formats(2, FORMAT_TEXT));
                Assert.assertEquals(20, reference.size());
                int rowsWithNullElement = 0;
                for (int i = 0; i < 20; i++) {
                    if (perColumn.getQuick(i).getQuick(1).contains("NULL")) {
                        rowsWithNullElement++;
                    }
                }
                Assert.assertTrue("expected some NULL array elements", rowsWithNullElement > 0);
                assertRowsEqual(reference, perColumn);
            }
        });
    }

    @Test
    public void testBinaryIntervalRewindsAndDecimalResumesBehindVarchar() throws Exception {
        // A VARCHAR first column is exempt from the "doesn't fit" bail-out because it can be sent in
        // chunks, so calculateRecordTailSize() walks PAST it and sizes the later columns. That is the
        // only way to reach its INTERVAL arm - a STRING first column returns -1 straight away and the
        // walk never gets there. INTERVAL cannot be sized exactly, so it must rewind cleanly. DECIMAL
        // is exactly sizeable and resumable, so the same row shape must make forward progress.
        assertWithPgServerExtendedBinaryOnly((connection, binary, mode, port) -> {
            execute("""
                    CREATE TABLE resumable AS (
                      SELECT rnd_str(4000, 4000, 0)::varchar AS v
                      FROM long_sequence(1))""");

            try (RawPGClient client = newRawClient(port)) {
                final short[] mixedFormats = {FORMAT_TEXT, FORMAT_BINARY};
                ObjList<ObjList<String>> rows = client.query(
                        "SELECT v, 1.5::decimal(10, 2) AS d FROM resumable",
                        mixedFormats
                );
                Assert.assertEquals(1, rows.size());
                Assert.assertEquals(2, rows.getQuick(0).size());
                Assert.assertEquals(4000, rows.getQuick(0).getQuick(0).length());
                Assert.assertNotNull(rows.getQuick(0).getQuick(1));

                final String intervalSql =
                        "SELECT v, interval('2020-01-01', '2021-01-01') AS i FROM resumable";
                try {
                    client.query(intervalSql, mixedFormats);
                    Assert.fail("expected a send-buffer error for: " + intervalSql);
                } catch (AssertionError e) {
                    TestUtils.assertContains(e.getMessage(), "not enough space in send buffer");
                }
            }
        });
    }

    @Test
    public void testBinaryStridedDoubleArrayDeclaresCorrectRowLength() throws Exception {
        assertWithPgServerExtendedBinaryOnly((connection, binary, mode, port) -> {
            final StringBuilder arrayLiteral = new StringBuilder("ARRAY[");
            for (int row = 0; row < 10; row++) {
                if (row > 0) {
                    arrayLiteral.append(',');
                }
                arrayLiteral.append('[');
                for (int col = 0; col < 10; col++) {
                    if (col > 0) {
                        arrayLiteral.append(',');
                    }
                    final int flatIndex = 10 * row + col;
                    if (flatIndex % 5 == 0) {
                        arrayLiteral.append("NULL");
                    } else {
                        arrayLiteral.append(flatIndex).append(".0");
                    }
                }
                arrayLiteral.append(']');
            }
            arrayLiteral.append(']');
            execute("CREATE TABLE strided AS (SELECT " + arrayLiteral
                    + " AS a FROM long_sequence(2))");

            try (PreparedStatement stmt = connection.prepareStatement(
                    "SELECT array_count(a[3:,3:]) FROM strided");
                 ResultSet rs = stmt.executeQuery()) {
                Assert.assertTrue(rs.next());
                Assert.assertEquals(56, rs.getInt(1));
                Assert.assertTrue(rs.next());
                Assert.assertEquals(56, rs.getInt(1));
                Assert.assertFalse(rs.next());
            }

            try (RawPGClient client = newRawClient(port)) {
                ObjList<ObjList<String>> rows = client.query(
                        "SELECT a[3:,3:] FROM strided",
                        formats(1, FORMAT_BINARY)
                );
                Assert.assertEquals(2, rows.size());
                for (int i = 0; i < rows.size(); i++) {
                    Assert.assertEquals(1, rows.getQuick(i).size());
                }
            }
        }, () -> sendBufferSize = 512);
    }

    @Test
    public void testBinaryStridedEmptyArrayDeclaresCorrectRowLength() throws Exception {
        // Slicing to an empty first dimension resets the view to vanilla. Transposing it then makes
        // the (2,2,0) view non-vanilla, which must still short-circuit null counting: recursing into
        // a zero-cardinality strided array would divide by a zero child cardinality.
        assertWithPgServerExtendedBinaryOnly((connection, binary, mode, port) -> {
            execute("""
                    CREATE TABLE empty3d AS (
                      SELECT rnd_double_array(3, 0, 0, 2, 2, 2) AS a
                      FROM long_sequence(2))""");

            final String empty = "transpose(a[1:1])";
            try (PreparedStatement stmt = connection.prepareStatement(
                    "SELECT dim_length(" + empty + ", 1), "
                            + "dim_length(" + empty + ", 2), "
                            + "dim_length(" + empty + ", 3) FROM empty3d");
                 ResultSet rs = stmt.executeQuery()) {
                Assert.assertTrue(rs.next());
                Assert.assertEquals(2, rs.getInt(1));
                Assert.assertEquals(2, rs.getInt(2));
                Assert.assertEquals(0, rs.getInt(3));
            }

            try (RawPGClient client = newRawClient(port)) {
                ObjList<ObjList<String>> rows = client.query(
                        "SELECT " + empty + " FROM empty3d",
                        formats(1, FORMAT_BINARY)
                );
                Assert.assertEquals(2, rows.size());
                for (int i = 0; i < rows.size(); i++) {
                    Assert.assertEquals(1, rows.getQuick(i).size());
                }
            }
        });
    }

    @Test
    public void testBinaryStridedThreeDimensionalArrayDeclaresCorrectRowLength() throws Exception {
        assertWithPgServerExtendedBinaryOnly((connection, binary, mode, port) -> {
            final int dimLen = 6;
            final StringBuilder arrayLiteral = new StringBuilder("ARRAY[");
            int expectedNotNullCount = 0;
            for (int plane = 0; plane < dimLen; plane++) {
                if (plane > 0) {
                    arrayLiteral.append(',');
                }
                arrayLiteral.append('[');
                for (int row = 0; row < dimLen; row++) {
                    if (row > 0) {
                        arrayLiteral.append(',');
                    }
                    arrayLiteral.append('[');
                    for (int col = 0; col < dimLen; col++) {
                        if (col > 0) {
                            arrayLiteral.append(',');
                        }
                        final int flatIndex = dimLen * dimLen * plane + dimLen * row + col;
                        if (flatIndex % 7 == 0) {
                            // DOUBLE-array NULL elements use the NaN sentinel internally.
                            arrayLiteral.append("NULL");
                        } else {
                            arrayLiteral.append(flatIndex).append(".0");
                            if (plane > 0 && row > 0 && col > 0) {
                                expectedNotNullCount++;
                            }
                        }
                    }
                    arrayLiteral.append(']');
                }
                arrayLiteral.append(']');
            }
            arrayLiteral.append(']');
            execute("CREATE TABLE strided3d AS (SELECT " + arrayLiteral
                    + " AS a FROM long_sequence(2))");

            final String slice = "a[2:,2:,2:]";
            try (PreparedStatement stmt = connection.prepareStatement(
                    "SELECT array_count(" + slice + ") FROM strided3d");
                 ResultSet rs = stmt.executeQuery()) {
                Assert.assertTrue(rs.next());
                Assert.assertEquals(expectedNotNullCount, rs.getInt(1));
                Assert.assertTrue(rs.next());
                Assert.assertEquals(expectedNotNullCount, rs.getInt(1));
                Assert.assertFalse(rs.next());
            }

            try (RawPGClient client = newRawClient(port)) {
                ObjList<ObjList<String>> rows = client.query(
                        "SELECT " + slice + " FROM strided3d",
                        formats(1, FORMAT_BINARY)
                );
                Assert.assertEquals(2, rows.size());
                for (int i = 0; i < rows.size(); i++) {
                    Assert.assertEquals(1, rows.getQuick(i).size());
                }
            }
        }, () -> sendBufferSize = 512);
    }

    @Test
    public void testCachedLongArrayResultsAreRejectedWithActionableError() throws Exception {
        assertMemoryLeak(() -> {
            final IntList inParameterTypes = new IntList();
            final LongList outParameterTypes = new LongList();

            final TypesAndSelect extendedPlan = new TypesAndSelect(
                    new EmptyTableRecordCursorFactory(newLongArrayMetadata()),
                    CompiledQuery.SELECT,
                    "SELECT",
                    inParameterTypes,
                    outParameterTypes
            );
            try (PGPipelineEntry entry = new PGPipelineEntry(engine)) {
                try {
                    entry.ofCachedSelect("cached_long_array", extendedPlan);
                    Assert.fail("expected cached LONG-array result rejection");
                } catch (PGMessageProcessingException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "array result sets are not supported");
                    TestUtils.assertContains(e.getFlyweightMessage(), "LONG");
                }
            }
            Assert.assertNull("ofCachedSelect must close a rejected cached plan", extendedPlan.getFactory());

            final TypesAndSelect simplePlan = new TypesAndSelect(
                    new EmptyTableRecordCursorFactory(newLongArrayMetadata()),
                    CompiledQuery.SELECT,
                    "SELECT",
                    inParameterTypes,
                    outParameterTypes
            );
            try (PGPipelineEntry entry = new PGPipelineEntry(engine)) {
                try {
                    entry.ofSimpleCachedSelect("cached_long_array", sqlExecutionContext, simplePlan);
                    Assert.fail("expected cached LONG-array result rejection");
                } catch (PGMessageProcessingException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "array result sets are not supported");
                    TestUtils.assertContains(e.getFlyweightMessage(), "LONG");
                } finally {
                    simplePlan.close();
                }
            }
        });
    }

    @Test
    public void testCompletePendingMessageOnErrorLogsSafelyAndDisconnects() throws Exception {
        assertWithPgServerExtendedBinaryOnly((connection, binary, mode, port) -> {
            final LogCapture capture = new LogCapture();
            capture.start();
            try {
                try (RawPGClient client = newRawClient(port)) {
                    client.query("SELECT * FROM test_partial_error_row()", formats(2, FORMAT_BINARY));
                    Assert.fail("expected disconnect when completing a partial DataRow fails");
                } catch (IOException ignored) {
                    // Server disconnects once completePendingMessageOnError fails to finish the DataRow.
                }
                capture.waitFor("could not complete pgwire message");
            } finally {
                capture.stop();
            }
        });
    }

    @Test
    public void testLongArrayParametersAreRejectedWithActionableError() throws Exception {
        assertWithPgServerExtendedBinaryOnly((connection, binary, mode, port) -> {
            try (RawPGClient client = newRawClient(port)) {
                try {
                    client.queryParam("SELECT $1 AS arr", PG_OID_INT8_ARRAY, "{1,2}", FORMAT_TEXT);
                    Assert.fail("expected a rejection");
                } catch (AssertionError e) {
                    TestUtils.assertContains(e.getMessage(), "array bind variables are not supported");
                    TestUtils.assertContains(e.getMessage(), "LONG");
                }
            }

            try (RawPGClient client = newRawClient(port)) {
                try {
                    client.queryBinaryLongArrayParam("SELECT $1 AS arr", new long[]{1, 2}, FORMAT_TEXT);
                    Assert.fail("expected a rejection");
                } catch (AssertionError e) {
                    TestUtils.assertContains(e.getMessage(), "array bind variables are not supported");
                    TestUtils.assertContains(e.getMessage(), "LONG");
                }
            }
        });
    }

    @Test
    public void testLongArrayResultsAreRejectedWithActionableError() throws Exception {
        assertWithPgServerExtendedBinaryOnly((connection, binary, mode, port) -> {
            try (RecordCursorFactory factory = select("SELECT * FROM test_long_array_result()")) {
                Assert.assertEquals(
                        ColumnType.encodeArrayType(ColumnType.LONG, 1, false),
                        factory.getMetadata().getColumnType(0)
                );
            }
            try (RawPGClient client = newRawClient(port)) {
                assertLongArrayResultRejected(client, FORMAT_TEXT);
                client.assertHealthy();
                assertLongArrayResultRejected(client, FORMAT_BINARY);
                client.assertHealthy();
            }
        });

        assertWithPgServer(Mode.SIMPLE, false, -1, (connection, binary, mode, port) -> {
            try (Statement statement = connection.createStatement()) {
                try {
                    statement.executeQuery("SELECT * FROM test_long_array_result()");
                    Assert.fail("expected LONG-array result rejection");
                } catch (SQLException e) {
                    final String message = e.getMessage();
                    final String rejection = "array result sets are not supported";
                    TestUtils.assertContains(message, rejection);
                    TestUtils.assertContains(message, "LONG");
                    Assert.assertEquals(
                            "simple-query error text must not be duplicated",
                            message.indexOf(rejection),
                            message.lastIndexOf(rejection)
                    );
                }
                try (ResultSet resultSet = statement.executeQuery("SELECT 1")) {
                    Assert.assertTrue(resultSet.next());
                    Assert.assertEquals(1, resultSet.getInt(1));
                }
            }
        });
    }

    @Test
    public void testBinaryVarcharArrayIsRejectedWithActionableError() throws Exception {
        // outColBinArr() only encodes DOUBLE elements. A varchar array reaches
        // a projection through a bind variable, and asking for it in binary used to trip an
        // unconditional AssertionError inside countNotNull() - a critical log line and an opaque
        // "Unsupported array element type: 26" for what is a plain limitation.
        assertWithPgServerExtendedBinaryOnly((connection, binary, mode, port) -> {
            try (RawPGClient client = newRawClient(port)) {
                try {
                    client.queryParam("SELECT $1 AS arr", PG_OID_VARCHAR_ARRAY, "{hello,world}", FORMAT_BINARY);
                    Assert.fail("expected a rejection");
                } catch (AssertionError e) {
                    TestUtils.assertContains(e.getMessage(), "binary result format is not supported for arrays");
                    TestUtils.assertContains(e.getMessage(), "VARCHAR");
                }
                // the text format is the supported path and must keep working
                ObjList<ObjList<String>> rows =
                        client.queryParam("SELECT $1 AS arr", PG_OID_VARCHAR_ARRAY, "{hello,world}", FORMAT_TEXT);
                Assert.assertEquals(1, rows.size());
                Assert.assertEquals("{hello,world}", rows.getQuick(0).getQuick(0));
            }
        });
    }

    @Test
    public void testEmptyArrayDeclaresCorrectRowLength() throws Exception {
        // arrayToText() short-circuits an empty array to "{}" whatever its shape, so the shape walk
        // that sizes the literal must not run for it.
        assertWithPgServerExtendedBinaryOnly((connection, binary, mode, port) -> {
            execute("""
                    CREATE TABLE emptyarr AS (
                      SELECT rnd_str(400, 400, 0) AS pad,
                             rnd_double_array(1, 0, 0, 0) AS a1
                      FROM long_sequence(20))""");

            final String sql = "SELECT pad, a1 FROM emptyarr";
            try (RawPGClient client = newRawClient(port)) {
                ObjList<ObjList<String>> perColumn = client.query(sql, formats(2, FORMAT_TEXT));
                Assert.assertEquals(20, perColumn.size());
                for (int i = 0; i < 20; i++) {
                    Assert.assertEquals("{}", perColumn.getQuick(i).getQuick(1));
                }
            }
        });
    }

    @Test
    public void testGeoHashIPv4AndNullInBinaryFormatAreNotDroppedFromTheRow() throws Exception {
        // pgwire advertises IPv4, every geohash width and a NULL-typed column as PG_VARCHAR, so a
        // driver that asks for binary on the types it can decode asks for binary here. Each of
        // these needs its own BINARY_TYPE_* label in outRecord(): without one the arm falls to
        // "default" and emits no bytes for a field the DataRow header still counts.
        assertWithPgServerExtendedBinaryOnly((connection, binary, mode, port) -> {
            execute("""
                    CREATE TABLE geo AS (
                      SELECT rnd_ipv4() AS ip,
                             rnd_geohash(5) AS g1,
                             rnd_geohash(15) AS g3,
                             rnd_geohash(30) AS g6,
                             rnd_geohash(60) AS g12,
                             rnd_geohash(3) AS gbits
                      FROM long_sequence(19))""");
            // an all-NULL row, so the NULL arms of the IPv4 and geohash writers are covered too
            execute("INSERT INTO geo VALUES (null, null, null, null, null, null)");

            // "null AS n" has to sit in the projection, not in the table: only there does the
            // column keep ColumnType.NULL, which is the tag that had no binary label
            final String sql = "SELECT ip, g1, g3, g6, g12, gbits, null AS n FROM geo";
            try (RawPGClient client = newRawClient(port)) {
                ObjList<ObjList<String>> asText = client.query(sql, formats(7, FORMAT_TEXT));
                ObjList<ObjList<String>> asBinary = client.query(sql, formats(7, FORMAT_BINARY));

                Assert.assertEquals(20, asText.size());
                Assert.assertEquals(20, asBinary.size());
                // assert the shape of the values independently, so a regression that broke BOTH
                // renderings the same way cannot slip through assertRowsEqual()
                int nullRows = 0;
                for (int i = 0; i < 20; i++) {
                    ObjList<String> row = asBinary.getQuick(i);
                    Assert.assertEquals("column count of row " + i, 7, row.size());
                    Assert.assertNull("n must be NULL", row.getQuick(6));
                    if (row.getQuick(0) == null) {
                        nullRows++;
                        for (int j = 0; j < 6; j++) {
                            Assert.assertNull("row " + i + " column " + j, row.getQuick(j));
                        }
                        continue;
                    }
                    Assert.assertTrue("ip " + row.getQuick(0), row.getQuick(0).matches("\\d+\\.\\d+\\.\\d+\\.\\d+"));
                    Assert.assertEquals("g1", 1, row.getQuick(1).length());
                    Assert.assertEquals("g3", 3, row.getQuick(2).length());
                    Assert.assertEquals("g6", 6, row.getQuick(3).length());
                    Assert.assertEquals("g12", 12, row.getQuick(4).length());
                    // 3 bits is not a whole number of base-32 chars, so it renders as a bit string
                    Assert.assertTrue("gbits " + row.getQuick(5), row.getQuick(5).matches("[01]{3}"));
                }
                Assert.assertEquals("the all-NULL row must be present", 1, nullRows);
                // these types have no distinct binary encoding: they go out as varchar text under
                // either format code, so the two result sets must also agree
                assertRowsEqual(asText, asBinary);
            }
        });
    }

    @Test
    public void testLong128IsRejectedInsteadOfDroppingTheField() throws Exception {
        // LONG128 had no arm in outRecord()'s switch at all - not even a text one - so it fell to
        // "default" and wrote no bytes for a counted field. That desynchronised the client in plain
        // text mode, which is what every driver uses by default. No egress path renders LONG128, so
        // the query must fail cleanly instead.
        assertWithPgServerExtendedBinaryOnly((connection, binary, mode, port) -> {
            final String sql = "SELECT to_long128(1L, 2L) AS v, x FROM long_sequence(3)";
            try (RawPGClient client = newRawClient(port)) {
                for (short code : new short[]{FORMAT_TEXT, FORMAT_BINARY}) {
                    try {
                        client.query(sql, formats(2, code));
                        Assert.fail("expected a rejection for format code " + code);
                    } catch (AssertionError e) {
                        final String message = e.getMessage();
                        final String rejection = "unsupported column type in result set";
                        TestUtils.assertContains(message, rejection);
                        TestUtils.assertContains(message, "LONG128");
                        Assert.assertEquals(
                                "extended-query error text must not be duplicated [formatCode=" + code + ']',
                                message.indexOf(rejection),
                                message.lastIndexOf(rejection)
                        );
                    }
                }
            }
        });
    }

    @Test
    public void testNullArrayBehindOverBufferVarcharStillStreams() throws Exception {
        // A NULL array renders the same 4-byte NULL marker under either format code, so its tail
        // contribution is still exact and the row remains resumable across send buffers. Bailing
        // out of calculateRecordTailSize() for every text array would turn this row into an error.
        assertWithPgServerExtendedBinaryOnly((connection, binary, mode, port) -> {
            execute("""
                    CREATE TABLE nullarr AS (
                      SELECT rnd_str(4000, 4000, 0)::varchar AS v,
                             null::double[] AS a
                      FROM long_sequence(1))""");

            try (RawPGClient client = newRawClient(port)) {
                ObjList<ObjList<String>> rows = client.query("SELECT v, a FROM nullarr", formats(2, FORMAT_TEXT));
                Assert.assertEquals(1, rows.size());
                Assert.assertEquals(4000, rows.getQuick(0).getQuick(0).length());
                Assert.assertNull(rows.getQuick(0).getQuick(1));
            }
        });
    }

    @Test
    public void testOverBufferRowWithTextArrayReportsSufficientRequiredSize() throws Exception {
        // A text array cannot be split across send buffers (outColTxtArr() renders atomically via
        // NoopArrayWriteState), so a row that does not fit on its own must fail with an explicit
        // error naming the size to configure. Two things are under test:
        //   1. estimateColumnTxtSize() has an ARRAY arm, so a text array whose text and binary
        //      sizes differ still produces a useful required-size estimate;
        //   2. the size it names really is an upper bound. The array below has shape (2,1,1) with
        //      max-width double literals, which is the case a flat per-element brace allowance
        //      under-counts: arrayToText() emits one brace pair per shape-tree node (5 here), not
        //      one per element (2).
        assertWithPgServerExtendedBinaryOnly((connection, binary, mode, port) -> {
            execute("""
                    CREATE TABLE big AS (
                      SELECT rnd_str(4000, 4000, 0)::varchar AS pad,
                             ARRAY[[[-1.2345678901234567E-308]], [[-1.2345678901234567E-308]]] AS a1
                      FROM long_sequence(1))""");

            // the true rendered widths, read back through a query small enough to fit the buffer
            final int padLen;
            final int arrLen;
            try (PreparedStatement stmt = connection.prepareStatement(
                    "SELECT length(pad), length(a1::varchar) FROM big");
                 ResultSet rs = stmt.executeQuery()) {
                Assert.assertTrue(rs.next());
                padLen = rs.getInt(1);
                arrLen = rs.getInt(2);
            }
            // estimateRecordSize() includes the DataRow envelope and each column's length prefix
            final int trueRowSize = DATA_ROW_HEADER_SIZE
                    + (Integer.BYTES + padLen)
                    + (Integer.BYTES + arrLen);

            try (RawPGClient client = newRawClient(port)) {
                try {
                    client.query("SELECT pad, a1 FROM big", formats(2, FORMAT_TEXT));
                    Assert.fail("expected a send-buffer error");
                } catch (AssertionError e) {
                    final String message = e.getMessage();
                    TestUtils.assertContains(message, "not enough space in send buffer");
                    TestUtils.assertContains(message, "sendBufferSize=1024");
                    final Matcher m = Pattern.compile("requiredSize=(\\d+)").matcher(message);
                    Assert.assertTrue("no requiredSize in: " + message, m.find());
                    final long requiredSize = Long.parseLong(m.group(1));
                    Assert.assertTrue(
                            "requiredSize=" + requiredSize + " must cover the row's " + trueRowSize
                                    + " bytes (pad=" + padLen + ", array literal=" + arrLen + ")",
                            requiredSize >= trueRowSize
                    );
                }
            }
        });
    }

    @Test
    public void testOversizedEmptyArrayReportsSufficientRequiredSize() throws Exception {
        // Reaching arrayTxtSize() needs a row that does not fit the send buffer on its own. The
        // empty-array short-circuit matters because arrayToText() renders "{}" whatever the shape:
        // without it, a shape carrying a zero dimension counts astronomically many phantom braces.
        assertWithPgServerExtendedBinaryOnly((connection, binary, mode, port) -> {
            execute("""
                    CREATE TABLE oversized AS (
                      SELECT rnd_str(4000, 4000, 0)::varchar AS pad,
                             rnd_double_array(1, 0, 0, 0) AS empty
                      FROM long_sequence(1))""");

            final int emptyLen = renderedByteLength(connection, "SELECT empty FROM oversized");
            Assert.assertEquals("an empty array renders as {}", 2, emptyLen);

            try (RawPGClient client = newRawClient(port)) {
                assertRequiredSizeCoversRow(client, "SELECT pad, empty FROM oversized", 4000, emptyLen);
            }
        });
    }

    @Test
    public void testOversizedVarcharArrayReportsSufficientRequiredSize() throws Exception {
        // A varchar element has no width bound, so arrayTxtSize() measures the elements instead of
        // charging them the 24-byte double budget. The literal has to clear 2 * sendBufferSize too,
        // or the floor PGConnectionContext applies would answer instead of the estimate.
        assertWithPgServerExtendedBinaryOnly((connection, binary, mode, port) -> {
            final StringBuilder big = new StringBuilder("{");
            for (int i = 0; i < 4_000; i++) {
                big.append('a');
            }
            big.append('}');
            final String literal = big.toString();

            try (RawPGClient client = newRawClient(port)) {
                try {
                    client.queryParam("SELECT $1 AS arr", PG_OID_VARCHAR_ARRAY, literal, FORMAT_TEXT);
                    Assert.fail("expected a send-buffer error");
                } catch (AssertionError e) {
                    final String message = e.getMessage();
                    TestUtils.assertContains(message, "not enough space in send buffer");
                    final Matcher m = Pattern.compile("requiredSize=(\\d+)").matcher(message);
                    Assert.assertTrue("no requiredSize in: " + message, m.find());
                    // the literal round-trips unchanged, so the field needs its length plus a prefix
                    Assert.assertTrue(
                            "requiredSize=" + m.group(1) + " must cover the " + literal.length()
                                    + "-byte array literal",
                            Long.parseLong(m.group(1)) >= Integer.BYTES + literal.length()
                    );
                }
            }
        });
    }

    @Test
    public void testOversizedStridedVarcharArrayReportsSufficientRequiredSize() throws Exception {
        // Binary varchar-array binds use a non-vanilla view even for canonical one-dimensional input.
        // Its elements have no fixed width, so the overflow estimate must follow the strides and
        // measure the value instead of falling back to the fixed-width numeric allowance.
        assertWithPgServerExtendedBinaryOnly((connection, binary, mode, port) -> {
            final String value = "a".repeat(4_000);
            final int renderedArrayLength = value.length() + 2; // {value}
            final long trueRowSize = DATA_ROW_HEADER_SIZE + Integer.BYTES + renderedArrayLength;

            try (RawPGClient client = newRawClient(port)) {
                try {
                    client.queryBinaryVarcharArrayParam(
                            "SELECT $1 AS arr", new String[]{value}, FORMAT_TEXT
                    );
                    Assert.fail("expected a send-buffer error");
                } catch (AssertionError e) {
                    final String message = e.getMessage();
                    TestUtils.assertContains(message, "not enough space in send buffer");
                    final Matcher m = Pattern.compile("requiredSize=(\\d+)").matcher(message);
                    Assert.assertTrue("no requiredSize in: " + message, m.find());
                    final long requiredSize = Long.parseLong(m.group(1));
                    Assert.assertTrue(
                            "requiredSize=" + requiredSize + " must cover the row's " + trueRowSize + " bytes",
                            requiredSize >= trueRowSize
                    );
                }
            }
        });
    }

    @Test
    public void testSimpleCachedSelectLogsNonAsciiErrorSafely() throws Exception {
        assertWithPgServer(CONN_AWARE_SIMPLE, (connection, binary, mode, port) -> {
            final LogCapture capture = new LogCapture();
            capture.start();
            try (Statement statement = connection.createStatement()) {
                statement.execute("CREATE TABLE \"t_caf\u00e9\" (x INT)");
                statement.execute("INSERT INTO \"t_caf\u00e9\" VALUES (1)");
                try (ResultSet rs = statement.executeQuery("SELECT * FROM \"t_caf\u00e9\"")) {
                    Assert.assertTrue(rs.next());
                    Assert.assertEquals(1, rs.getInt(1));
                }
                statement.execute("ALTER TABLE \"t_caf\u00e9\" ADD COLUMN y INT");
                try (ResultSet rs = statement.executeQuery("SELECT * FROM \"t_caf\u00e9\"")) {
                    Assert.assertTrue(rs.next());
                    Assert.assertEquals(1, rs.getInt(1));
                    Assert.assertEquals(2, rs.getMetaData().getColumnCount());
                }
                capture.waitFor("could not use cached select");
            } finally {
                capture.stop();
            }
        });
    }

    @Test
    public void testSingleBinaryFormatCodeAppliesToEveryColumn() throws Exception {
        // One format code covers all columns (getPgResultSetColumnFormatCode() reads codes.get(0)
        // when the count is <= 1), which is the shape libpq-style binary clients send. It reaches
        // the same BINARY_TYPE_* labels as per-column codes, so it needs its own case.
        assertWithPgServerExtendedBinaryOnly((connection, binary, mode, port) -> {
            execute("""
                    CREATE TABLE geo1 AS (
                      SELECT rnd_ipv4() AS ip,
                             rnd_geohash(30) AS g6
                      FROM long_sequence(5))""");

            final String sql = "SELECT ip, g6, null AS n FROM geo1";
            try (RawPGClient client = newRawClient(port)) {
                ObjList<ObjList<String>> allBinary = client.query(sql, formats(1, FORMAT_BINARY));
                ObjList<ObjList<String>> allText = client.query(sql, formats(1, FORMAT_TEXT));
                Assert.assertEquals(5, allBinary.size());
                for (int i = 0; i < 5; i++) {
                    Assert.assertEquals(3, allBinary.getQuick(i).size());
                    Assert.assertEquals(6, allBinary.getQuick(i).getQuick(1).length());
                    Assert.assertNull(allBinary.getQuick(i).getQuick(2));
                }
                assertRowsEqual(allText, allBinary);
            }
        });
    }

    @Test
    public void testTextArrayShorterThanBinary() throws Exception {
        // The other sign of the same defect: a 1-element array's text literal ("{1.5}" = 5 bytes)
        // is SHORTER than its binary encoding (24-byte header + 12), so the stale prediction
        // over-declared the row and the client blocked waiting for bytes never sent. That path
        // fails as a socket timeout rather than a framing assertion, so it needs its own case.
        assertWithPgServerExtendedBinaryOnly((connection, binary, mode, port) -> {
            execute("""
                    CREATE TABLE arr1 AS (
                      SELECT rnd_str(400, 400, 0) AS pad,
                             ARRAY[1.5] AS a1
                      FROM long_sequence(20))""");

            final String sql = "SELECT pad, a1 FROM arr1";
            try (RawPGClient client = newRawClient(port)) {
                ObjList<ObjList<String>> perColumn = client.query(sql, formats(2, FORMAT_TEXT));
                Assert.assertEquals(20, perColumn.size());
                for (int i = 0; i < 20; i++) {
                    Assert.assertEquals("{1.5}", perColumn.getQuick(i).getQuick(1));
                }
            }
        });
    }

    @Test
    public void testTextArrayWithPerColumnFormatCodesDeclaresCorrectRowLength() throws Exception {
        // More than one result format code makes isTextFormat() false, which switches overflow
        // handling from "rewind the whole row" to "predict the tail size and patch the already
        // written length prefix". The prediction has to be exact.
        //
        // ARRAY_LEN pins the direction of the old defect: a 6-element array's text literal is
        // longer than its binary encoding, so the stale prediction under-declared the row and the
        // client read the next message from inside the payload. testTextArrayShorterThanBinary()
        // covers the opposite sign, where the client instead blocks forever.
        assertWithPgServerExtendedBinaryOnly((connection, binary, mode, port) -> {
            execute("""
                    CREATE TABLE arr AS (
                      SELECT rnd_str(400, 400, 0) AS pad,
                             rnd_double_array(1, 0, 0, 6) AS a1
                      FROM long_sequence(20))""");

            final String sql = "SELECT pad, a1 FROM arr";
            try (RawPGClient client = newRawClient(port)) {
                // one format code takes the known good atomic-rewind path, and is the reference
                ObjList<ObjList<String>> reference = client.query(sql, formats(1, FORMAT_TEXT));
                ObjList<ObjList<String>> perColumn = client.query(sql, formats(2, FORMAT_TEXT));

                Assert.assertEquals(20, reference.size());
                for (int i = 0; i < 20; i++) {
                    ObjList<String> row = perColumn.getQuick(i);
                    Assert.assertEquals("column count of row " + i, 2, row.size());
                    Assert.assertEquals("pad length of row " + i, 400, row.getQuick(0).length());
                    // a 6-element 1-D double array literal: {d,d,d,d,d,d}
                    Assert.assertTrue("array literal " + row.getQuick(1),
                            row.getQuick(1).startsWith("{") && row.getQuick(1).endsWith("}"));
                    Assert.assertEquals("array element count of row " + i,
                            6, row.getQuick(1).split(",").length);
                }
                assertRowsEqual(reference, perColumn);
            }
        });
    }

    @Test
    public void testTextIntervalDecimalAndStringArrayOverBufferBehavior() throws Exception {
        // INTERVAL previously lacked a text-size estimate, while ARRAY_STRING lacked a binary-size
        // arm. DECIMAL pins the existing precision-aware text estimate alongside those new paths.
        // Asserting the error message alone would not pin the sizes, so compare requiredSize against
        // what each row actually renders to.
        assertWithPgServerExtendedBinaryOnly((connection, binary, mode, port) -> {
            execute("CREATE TABLE wide AS "
                    + "(SELECT rnd_str(4000, 4000, 0)::varchar AS pad FROM long_sequence(1))");

            final int intervalLen = renderedByteLength(connection,
                    "SELECT interval('2020-01-01', '2021-01-01') FROM long_sequence(1)");
            final int decimalLen = renderedByteLength(connection,
                    "SELECT 1.5::decimal(10, 2) FROM long_sequence(1)");
            final int schemasLen = renderedByteLength(connection,
                    "SELECT current_schemas(true) FROM long_sequence(1)");

            try (RawPGClient client = newRawClient(port)) {
                assertRequiredSizeCoversRow(client,
                        "SELECT pad, interval('2020-01-01', '2021-01-01') AS i FROM wide", 4000, intervalLen);
                assertRequiredSizeCoversRow(client,
                        "SELECT pad, 1.5::decimal(10, 2) AS d FROM wide", 4000, decimalLen);
                // ARRAY_STRING is sized exactly by calculateColumnBinSize()'s STRING fall-through,
                // so it resumes behind VARCHAR instead of taking the oversized-row error path.
                final ObjList<ObjList<String>> rows = client.query(
                        "SELECT pad, current_schemas(true) AS s FROM wide", formats(2, FORMAT_TEXT));
                Assert.assertEquals(1, rows.size());
                Assert.assertEquals(4000, rows.getQuick(0).getQuick(0).length());
                Assert.assertEquals(schemasLen, rows.getQuick(0).getQuick(1).length());
            }
        });
    }

    /**
     * Drives a row too large for the whole send buffer and checks the {@code requiredSize} the
     * server names really covers it. That is the only assertion that pins the per-type text-size
     * formulas: the error message alone is produced whatever number they return.
     *
     * @param valueLen rendered byte length of the second column, measured over a query small
     *                 enough to fit the buffer
     */
    private static void assertRequiredSizeCoversRow(
            RawPGClient client, String selectSql, int padLen, int valueLen
    ) throws IOException {
        // estimateRecordSize() includes the DataRow envelope and each column's length prefix
        final int trueRowSize = DATA_ROW_HEADER_SIZE
                + (Integer.BYTES + padLen)
                + (Integer.BYTES + valueLen);
        try {
            client.query(selectSql, formats(2, FORMAT_TEXT));
            Assert.fail("expected a send-buffer error for: " + selectSql);
        } catch (AssertionError e) {
            final String message = e.getMessage();
            TestUtils.assertContains(message, "not enough space in send buffer");
            final Matcher m = Pattern.compile("requiredSize=(\\d+)").matcher(message);
            Assert.assertTrue("no requiredSize in: " + message, m.find());
            final long requiredSize = Long.parseLong(m.group(1));
            Assert.assertTrue(
                    selectSql + ": requiredSize=" + requiredSize + " must cover the row's "
                            + trueRowSize + " bytes (pad=" + padLen + ", value=" + valueLen + ")",
                    requiredSize >= trueRowSize
            );
        }
    }

    /**
     * Renders one value through a query small enough to fit the send buffer, and measures it.
     */
    private static int renderedByteLength(Connection connection, String sql) throws Exception {
        try (PreparedStatement stmt = connection.prepareStatement(sql);
             ResultSet rs = stmt.executeQuery()) {
            Assert.assertTrue(rs.next());
            final String rendered = rs.getString(1);
            Assert.assertNotNull("expected a rendered value from " + sql, rendered);
            return rendered.getBytes(StandardCharsets.UTF_8).length;
        }
    }

    private static void assertRowsEqual(ObjList<ObjList<String>> expected, ObjList<ObjList<String>> actual) {
        Assert.assertEquals("row count", expected.size(), actual.size());
        for (int i = 0, n = expected.size(); i < n; i++) {
            ObjList<String> e = expected.getQuick(i);
            ObjList<String> a = actual.getQuick(i);
            Assert.assertEquals("column count of row " + i, e.size(), a.size());
            for (int j = 0, m = e.size(); j < m; j++) {
                Assert.assertEquals("row " + i + " column " + j, e.getQuick(j), a.getQuick(j));
            }
        }
    }

    private static void assertLongArrayResultRejected(RawPGClient client, short resultFormat) throws IOException {
        try {
            client.query("SELECT * FROM test_long_array_result()", formats(1, resultFormat));
            Assert.fail("expected LONG-array result rejection");
        } catch (AssertionError e) {
            TestUtils.assertContains(e.getMessage(), "array result sets are not supported");
            TestUtils.assertContains(e.getMessage(), "LONG");
        }
    }

    private static short[] formats(int count, short code) {
        short[] codes = new short[count];
        for (int i = 0; i < count; i++) {
            codes[i] = code;
        }
        return codes;
    }

    private static GenericRecordMetadata newLongArrayMetadata() {
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata(
                "a",
                ColumnType.encodeArrayType(ColumnType.LONG, 1, false)
        ));
        return metadata;
    }

    private static RawPGClient newRawClient(int port) throws IOException {
        return new RawPGClient(port, MAX_MESSAGE_LEN, SOCKET_TIMEOUT_MS);
    }

    /**
     * Emits one row whose first VARCHAR column fits inside the 1024-byte send buffer while its
     * second BINARY column initially triggers a partial DataRow send (200 bytes) and then reports
     * a length exceeding max_blob_size_on_query on retry, exercising completePendingMessageOnError.
     */
    private static final class PartialErrorRowFunctionFactory implements FunctionFactory {
        private static final GenericRecordMetadata METADATA = new GenericRecordMetadata();
        private static final Utf8String PAD = new Utf8String("a".repeat(900));

        static {
            METADATA.add(new TableColumnMetadata("pad", ColumnType.VARCHAR));
            METADATA.add(new TableColumnMetadata("blob", ColumnType.BINARY));
        }

        @Override
        public String getSignature() {
            return "test_partial_error_row()";
        }

        @Override
        public boolean isCursor() {
            return true;
        }

        @Override
        public Function newInstance(
                int position,
                ObjList<Function> args,
                IntList argPositions,
                CairoConfiguration configuration,
                SqlExecutionContext sqlExecutionContext
        ) {
            return new CursorFunction(new AbstractRecordCursorFactory(METADATA) {
                @Override
                public RecordCursor getCursor(SqlExecutionContext executionContext) {
                    return new NoRandomAccessRecordCursor() {
                        private final BinarySequence largeBlob = new SizedBlob(1024 * 1024);
                        private final BinarySequence oversizedForBufferBlob = new SizedBlob(1200);
                        private final Record record = new Record() {
                            @Override
                            public BinarySequence getBin(int col) {
                                final int read = ++binReads;
                                if (read <= 2) {
                                    return smallBlob;
                                }
                                if (read == 3) {
                                    return oversizedForBufferBlob;
                                }
                                return largeBlob;
                            }

                            @Override
                            public Utf8Sequence getVarcharA(int col) {
                                return PAD;
                            }
                        };
                        private final BinarySequence smallBlob = new SizedBlob(200);
                        private int binReads;
                        private boolean isReturned;

                        @Override
                        public void close() {
                        }

                        @Override
                        public Record getRecord() {
                            return record;
                        }

                        @Override
                        public boolean hasNext() {
                            if (isReturned) {
                                return false;
                            }
                            isReturned = true;
                            return true;
                        }

                        @Override
                        public long preComputedStateSize() {
                            return 0;
                        }

                        @Override
                        public long size() {
                            return 1;
                        }

                        @Override
                        public void toTop() {
                            isReturned = false;
                            binReads = 0;
                        }
                    };
                }

                @Override
                public boolean recordCursorSupportsRandomAccess() {
                    return false;
                }
            });
        }

        private static final class SizedBlob implements BinarySequence {
            private final long len;

            private SizedBlob(long len) {
                this.len = len;
            }

            @Override
            public byte byteAt(long index) {
                return (byte) 'x';
            }

            @Override
            public long length() {
                return len;
            }
        }
    }
}
