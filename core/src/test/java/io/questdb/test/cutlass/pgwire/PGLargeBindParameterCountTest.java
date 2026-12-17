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

import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.test.tools.LogCapture;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.sql.Types;

public class PGLargeBindParameterCountTest extends BasePGTest {

    @Test
    public void testJdbcMaxUnsignedShortParameters() throws Exception {
        final int paramCount = 65_535;
        // Runs at the shipped 1 MiB default recvBufferSize.
        assertWithPgServer(
                Mode.EXTENDED,
                true,
                -2,
                (connection, binary, mode, port) -> {
                    execute("CREATE TABLE t (x INT)");
                    execute("INSERT INTO t VALUES (1), (32_768), (65_535), (70_000)");

                    final String sql = buildInQuery("SELECT x FROM t WHERE x IN (", "?", paramCount, ") ORDER BY x");
                    final StringSink sink = new StringSink();
                    try (PreparedStatement stmt = connection.prepareStatement(sql)) {
                        for (int i = 1; i <= paramCount; i++) {
                            stmt.setInt(i, i);
                        }
                        try (ResultSet rs = stmt.executeQuery()) {
                            assertResultSet(
                                    """
                                            x[INTEGER]
                                            1
                                            32768
                                            65535
                                            """,
                                    sink,
                                    rs
                            );
                        }
                    }
                }
        );
    }

    @Test
    public void testJdbcMoreThanShortMaxParameters() throws Exception {
        final int paramCount = 32_768;
        final String sql = buildInQuery("SELECT x FROM t WHERE x IN (", "?", paramCount, ") ORDER BY x");
        final StringSink sink = new StringSink();

        // Exercises pgjdbc sending 32_768 per-parameter format codes (binary and text) on unnamed statements.
        assertWithPgServer(CONN_AWARE_EXTENDED_LIMITED, (connection, binary, mode, port) -> {
            execute("CREATE TABLE t (x INT)");
            execute("INSERT INTO t VALUES (1), (100), (32_768), (50_000), (99_999)");

            try (PreparedStatement stmt = connection.prepareStatement(sql)) {
                for (int i = 1; i <= paramCount; i++) {
                    stmt.setInt(i, i);
                }
                try (ResultSet rs = stmt.executeQuery()) {
                    assertResultSet(
                            """
                                    x[INTEGER]
                                    1
                                    100
                                    32768
                                    """,
                            sink,
                            rs
                    );
                }

                // Re-execute with shifted values and a NULL bind variable.
                stmt.setNull(1, Types.INTEGER);
                for (int i = 2; i < paramCount; i++) {
                    stmt.setInt(i, i);
                }
                stmt.setInt(paramCount, 50_000);
                try (ResultSet rs = stmt.executeQuery()) {
                    assertResultSet(
                            """
                                    x[INTEGER]
                                    100
                                    50000
                                    """,
                            sink,
                            rs
                    );
                }
            }
        });
    }

    @Test
    public void testJdbcSimpleQueryCacheReconcile() throws Exception {
        assertWithPgServer(Mode.SIMPLE, false, -1, (connection, binary, mode, port) -> {
            final LogCapture capture = new LogCapture();
            try {
                final StringSink sink = new StringSink();
                try (Statement stmt = connection.createStatement()) {
                    capture.start();
                    try (ResultSet rs = stmt.executeQuery("SELECT 42 AS v")) {
                        assertResultSet(
                                """
                                        v[INTEGER]
                                        42
                                        """,
                                sink,
                                rs
                        );
                    }
                    capture.drain();
                    capture.assertLogged("cache=false");
                    capture.assertNotLogged("cache=true");

                    capture.start();
                    try (ResultSet rs = stmt.executeQuery("SELECT 42 AS v")) {
                        assertResultSet(
                                """
                                        v[INTEGER]
                                        42
                                        """,
                                sink,
                                rs
                        );
                    }
                    capture.drain();
                    capture.assertLogged("cache=true");
                    capture.assertNotLogged("cache=false");
                }

                // Populate tasCache with an extended query carrying 1 parameter OID for the same SQL,
                // then run a SIMPLE query so preCompile's msgParseReconcileParameterTypes(0, tas) rejects it.
                try (RawPGClient client = new RawPGClient(port)) {
                    client.sendParse("", "SELECT 43 AS v", 1, 1, RawPGClient.PG_OID_INT4);
                    ByteBuffer rest = ByteBuffer.allocate(2 * Short.BYTES);
                    rest.putShort((short) 0);
                    rest.putShort((short) 0);
                    client.sendRawBind("", "", 0, rest.array());
                    client.execute("");
                    client.sync();
                    assertIntRows(client.readRowsToReadyForQuery(), 43);

                    capture.start();
                    client.sendSimpleQuery("SELECT 43 AS v");
                    assertIntRows(client.readRowsToReadyForQuery(), 43);
                    capture.drain();
                    capture.assertLogged("cache=false");
                    capture.assertNotLogged("cache=true");
                }
            } finally {
                capture.stop();
            }
        });
    }

    @Test
    public void testRawBindAndParseBoundsErrors() throws Exception {
        assertWithPgServerExtendedBinaryOnly((connection, binary, mode, port) -> {
            execute("CREATE TABLE t (x INT, s VARCHAR)");
            execute("INSERT INTO t VALUES (1, ''), (2, 'hello world')");

            try (RawPGClient client = new RawPGClient(port)) {
                // 1. Truncated Parse declaring parameterTypeCount = 32_768 (0x8000) with 0 OID bytes.
                client.sendParse("", "SELECT 1", 32_768, 0, 0);
                assertErrorAndHealthy(client, "could not read parameters [parameterCount=32768");

                // 2. Truncated Bind declaring parameterFormatCodeCount = 32_768 (0x8000) with no body bytes.
                //    Previously stepped 65_536 bytes backwards before recvBuffer.
                client.sendParse("", "SELECT 1", 0, 0, 0);
                client.sendRawBind("", "", 32_768, null);
                assertErrorAndHealthy(client, "could not read parameter value count");

                // 3. Truncated Bind declaring parameterFormatCodeCount = 61_536 (0xf060, signed -4000).
                client.sendParse("", "SELECT 1", 0, 0, 0);
                client.sendRawBind("", "", 61_536, null);
                assertErrorAndHealthy(client, "could not read parameter value count");

                // 4. Truncated Bind declaring parameterFormatCodeCount = 0, parameterValueCount = 32_768 (0x8000)
                //    with no parameter value length bytes.
                ByteBuffer truncatedParamValues = ByteBuffer.allocate(Short.BYTES);
                truncatedParamValues.putShort((short) 32_768);
                client.sendParse("", "SELECT 1", 0, 0, 0);
                client.sendRawBind("", "", 0, truncatedParamValues.array());
                assertErrorAndHealthy(client, "malformed bind variable");

                // 5. Hostile Bind with negative parameter valueSize = -2.
                client.sendParse("", "SELECT $1::varchar", 0, 0, 0);
                client.sendBindSingleRawValueLen("", "", -2);
                assertErrorAndHealthy(client, "invalid bind variable value size [variableIndex=0, valueSize=-2]");

                // 6. Hostile Bind with negative parameter valueSize = Integer.MIN_VALUE.
                client.sendParse("", "SELECT $1::varchar", 0, 0, 0);
                client.sendBindSingleRawValueLen("", "", Integer.MIN_VALUE);
                assertErrorAndHealthy(client, "invalid bind variable value size [variableIndex=0, valueSize=-2147483648]");

                // 7. Hostile Bind with parameter valueSize exceeding msgLimit.
                client.sendParse("", "SELECT $1::varchar", 0, 0, 0);
                client.sendBindSingleRawValueLen("", "", 1_000_000);
                assertErrorAndHealthy(client, "bind variable value is beyond the message limit [variableIndex=0, valueSize=1000000]");

                // 8. Truncated Bind declaring columnFormatCodeCount = 32_768 (0x8000) with no format codes.
                ByteBuffer truncatedResultFormats = ByteBuffer.allocate(2 * Short.BYTES);
                truncatedResultFormats.putShort((short) 0);      // 0 parameter values
                truncatedResultFormats.putShort((short) 32_768); // 32_768 result format codes (0 bytes follow)
                client.sendParse("", "SELECT 1", 0, 0, 0);
                client.sendRawBind("", "", 0, truncatedResultFormats.array());
                assertErrorAndHealthy(client, "invalid result set format code count [value=32768]");

                // 9. Truncated Bind declaring columnFormatCodeCount = 2 with only 1 format code.
                ByteBuffer shortResultFormats = ByteBuffer.allocate(3 * Short.BYTES);
                shortResultFormats.putShort((short) 0); // 0 parameter values
                shortResultFormats.putShort((short) 2); // 2 result format codes
                shortResultFormats.putShort(RawPGClient.FORMAT_TEXT);
                client.sendParse("", "SELECT 1", 0, 0, 0);
                client.sendRawBind("", "", 0, shortResultFormats.array());
                assertErrorAndHealthy(client, "invalid result set format code count [value=2]");

                // 10. Valid NULL (-1) and empty string (0) parameter values, then a larger value on the same
                //     named statement to exercise parameterValueArenaPtr malloc and realloc.
                client.sendParse("s_arena", "SELECT $1::varchar, $2::varchar", 2, 2, RawPGClient.PG_OID_VARCHAR);
                client.sendBindStrings("", "s_arena", null, "");
                client.execute("");
                client.sync();
                ObjList<ObjList<String>> rows = client.readRowsToReadyForQuery();
                Assert.assertEquals(1, rows.size());
                Assert.assertNull(rows.getQuick(0).getQuick(0));
                Assert.assertEquals("", rows.getQuick(0).getQuick(1));

                final String big = "a".repeat(256);
                client.sendBindStrings("", "s_arena", big, big);
                client.execute("");
                client.sync();
                rows = client.readRowsToReadyForQuery();
                Assert.assertEquals(1, rows.size());
                Assert.assertEquals(big, rows.getQuick(0).getQuick(0));
                Assert.assertEquals(big, rows.getQuick(0).getQuick(1));

                // Re-bind with smaller values so arena capacity >= valueAreaSize (no realloc).
                client.sendBindStrings("", "s_arena", "x", "y");
                client.execute("");
                client.sync();
                rows = client.readRowsToReadyForQuery();
                Assert.assertEquals(1, rows.size());
                Assert.assertEquals("x", rows.getQuick(0).getQuick(0));
                Assert.assertEquals("y", rows.getQuick(0).getQuick(1));
            }
        });
    }

    @Test
    public void testRawBindLargeSelectFormatCodeCount() throws Exception {
        final int formatCount = 32_768;
        assertWithPgServerExtendedBinaryOnly((connection, binary, mode, port) -> {
            execute("CREATE TABLE t (x INT)");
            execute("INSERT INTO t VALUES (42)");

            try (RawPGClient client = new RawPGClient(port)) {
                // Valid SELECT with 32_768 result format codes (col 0 = binary, remaining = text).
                client.sendParse("", "SELECT x FROM t", 0, 0, 0);
                ByteBuffer rest = ByteBuffer.allocate(Short.BYTES + Short.BYTES + formatCount * Short.BYTES);
                rest.putShort((short) 0);           // 0 parameter values
                rest.putShort((short) formatCount); // 32_768 result format codes
                rest.putShort(RawPGClient.FORMAT_BINARY);
                for (int i = 1; i < formatCount; i++) {
                    rest.putShort(RawPGClient.FORMAT_TEXT);
                }
                client.sendRawBind("", "", 0, rest.array());
                client.execute("");
                client.sync();
                ObjList<byte[]> binaryCol0 = client.readSingleColumnBinaryRowsToReadyForQuery();
                Assert.assertEquals(1, binaryCol0.size());
                Assert.assertEquals(4, binaryCol0.getQuick(0).length);
                Assert.assertEquals(42, ByteBuffer.wrap(binaryCol0.getQuick(0)).getInt());

                // Non-SELECT (INSERT) with valid result format codes (hasResultSet() == false branch).
                client.sendParse("", "INSERT INTO t VALUES (99)", 0, 0, 0);
                ByteBuffer insertRest = ByteBuffer.allocate(3 * Short.BYTES);
                insertRest.putShort((short) 0); // 0 parameter values
                insertRest.putShort((short) 1); // 1 result format code
                insertRest.putShort(RawPGClient.FORMAT_TEXT);
                client.sendRawBind("", "", 0, insertRest.array());
                client.execute("");
                client.sync();
                Assert.assertEquals(0, client.readRowsToReadyForQuery().size());
            }
        });
    }

    @Test
    public void testRawParseZeroOidsAndBindMoreThanShortMaxFormatCodes() throws Exception {
        final int paramCount = 32_768;
        assertWithPgServerExtendedBinaryOnly((connection, binary, mode, port) -> {
            execute("CREATE TABLE t (x INT)");
            execute("INSERT INTO t VALUES (1), (100), (32_768), (99_999)");

            final String sql = buildInQuery("SELECT x FROM t WHERE x IN (", "$", paramCount, ") ORDER BY x");

            final LogCapture capture = new LogCapture();
            try (RawPGClient client = new RawPGClient(port)) {
                // 1. Pipelined Parse with 0 OIDs + Bind with 32_768 per-parameter text format codes.
                client.sendParse("", sql, 0, 0, 0);
                client.sendBindIntParams("", "", paramCount, RawPGClient.FORMAT_TEXT, paramCount, false);
                client.describePortal("");
                client.execute("");
                client.sync();
                assertIntRows(client.readRowsToReadyForQuery(), 1, 100, 32_768);

                // 2. Separate Parse + Sync followed by Bind so Bind starts at offset 0 of recvBuffer
                //    (the layout where negative parameterFormatCodeCount stepped 64 KiB before recvBuffer).
                client.sendParse("stmt_sep_32k", sql, 0, 0, 0);
                client.sync();
                client.readRowsToReadyForQuery();

                client.sendBindIntParams("", "stmt_sep_32k", paramCount, RawPGClient.FORMAT_TEXT, paramCount, false);
                client.execute("");
                client.sync();
                assertIntRows(client.readRowsToReadyForQuery(), 1, 100, 32_768);
                client.closeStatement("stmt_sep_32k");
                client.sync();
                client.readRowsToReadyForQuery();

                // 3. Single parameter format code (parameterFormatCodeCount = 1) for both binary and text with 32_768 values.
                client.sendParse("", sql, paramCount, paramCount, RawPGClient.PG_OID_INT4);
                client.sendBindIntParams("", "", 1, RawPGClient.FORMAT_BINARY, paramCount, true);
                client.execute("");
                client.sync();
                assertIntRows(client.readRowsToReadyForQuery(), 1, 100, 32_768);

                client.sendParse("", sql, paramCount, paramCount, RawPGClient.PG_OID_INT4);
                client.sendBindIntParams("", "", 1, RawPGClient.FORMAT_TEXT, paramCount, false);
                client.execute("");
                client.sync();
                assertIntRows(client.readRowsToReadyForQuery(), 1, 100, 32_768);

                // 4. Named prepared statement + named portal with 32_768 explicit OIDs.
                //    Use short SQL so QueryProgress does not truncate the trailing `cache=...` field:
                //    populate tasCache with an unnamed Parse carrying 32_768 OIDs, then create a named
                //    portal and assert cache=true (putting `(short)` back at msgParseReconcileParameterTypes
                //    would wrap 32_768 negative, reject the cached plan, and log cache=false).
                final String shortSql = "SELECT $1::int";
                client.sendParse("stmt_32k_cache", shortSql, paramCount, paramCount, RawPGClient.PG_OID_INT4);
                client.sync();
                client.readRowsToReadyForQuery();

                client.sendParse("", shortSql, paramCount, paramCount, RawPGClient.PG_OID_INT4);
                client.sendBindIntParams("", "", 1, RawPGClient.FORMAT_BINARY, 1, true);
                client.execute("");
                client.sync();
                assertIntRows(client.readRowsToReadyForQuery(), 1);

                capture.start();
                client.sendBindIntParams("portal_32k_cache", "stmt_32k_cache", 1, RawPGClient.FORMAT_BINARY, 1, true);
                client.execute("portal_32k_cache");
                client.sync();
                assertIntRows(client.readRowsToReadyForQuery(), 1);
                capture.drain();
                capture.assertLogged("cache=true");
                capture.assertNotLogged("cache=false");

                // 5. Repopulate tasCache with 32_768 OIDs (portal_32k_cache consumed the previous entry
                //    and portals are not returned to tasCache), then re-parse with 0 OIDs so
                //    msgParseReconcileParameterTypes rejects the cached plan (cache=false).
                client.sendParse("", shortSql, paramCount, paramCount, RawPGClient.PG_OID_INT4);
                client.sendBindIntParams("", "", 1, RawPGClient.FORMAT_BINARY, 1, true);
                client.execute("");
                client.sync();
                assertIntRows(client.readRowsToReadyForQuery(), 1);

                capture.start();
                client.sendParse("", shortSql, 0, 0, 0);
                client.sendBindIntParams("", "", 0, RawPGClient.FORMAT_TEXT, 1, false);
                client.execute("");
                client.sync();
                assertIntRows(client.readRowsToReadyForQuery(), 1);
                capture.drain();
                capture.assertLogged("cache=false");
                capture.assertNotLogged("cache=true");

                // 5b. tasCache now holds shortSql with 0 OIDs (from step 5 above). Creating a named
                //     portal from stmt_32k_cache (32_768 OIDs) hits tasCache, rejects the cached plan
                //     in processBind's msgParseReconcileParameterTypes(TypeContainer), and recompiles.
                capture.start();
                client.sendBindIntParams("portal_32k_mismatch", "stmt_32k_cache", 1, RawPGClient.FORMAT_BINARY, 1, true);
                client.execute("portal_32k_mismatch");
                client.sync();
                assertIntRows(client.readRowsToReadyForQuery(), 1);
                capture.drain();
                capture.assertLogged("cache=false");
                capture.assertNotLogged("cache=true");

                // 6. Full 32_768-parameter query through a named statement and named portal.
                client.sendParse("stmt_32k", sql, paramCount, paramCount, RawPGClient.PG_OID_INT4);
                client.sync();
                client.readRowsToReadyForQuery();

                client.sendBindIntParams("portal_32k", "stmt_32k", paramCount, RawPGClient.FORMAT_BINARY, paramCount, true);
                client.execute("portal_32k");
                client.sync();
                assertIntRows(client.readRowsToReadyForQuery(), 1, 100, 32_768);
            } finally {
                capture.stop();
            }
        });
    }

    @Test
    public void testRawRejectedBindDoesNotLeakOrCrashPortal() throws Exception {
        assertWithPgServerExtendedBinaryOnly((connection, binary, mode, port) -> {
            try (RawPGClient client = new RawPGClient(port)) {
                // Warm up two pooled PGPipelineEntry instances in one pipeline so both returned entries
                // have allocated and freed parameterValueArenaPtr before subsequent named statements and portals reuse them.
                client.sendParse("", "SELECT $1::varchar", 0, 0, 0);
                client.sendBindStrings("", "", "warmup1");
                client.execute("");
                client.sendParse("", "SELECT $1::varchar", 0, 0, 0);
                client.sendBindStrings("", "", "warmup2");
                client.execute("");
                client.sync();
                ObjList<ObjList<String>> warmupRows = client.readRowsToReadyForQuery();
                Assert.assertEquals(2, warmupRows.size());
                Assert.assertEquals("warmup1", warmupRows.getQuick(0).getQuick(0));
                Assert.assertEquals("warmup2", warmupRows.getQuick(1).getQuick(0));

                // 1. Named statement + named portal with rejected Bind payloads.
                client.sendParse("s_portal", "SELECT $1::varchar", 0, 0, 0);
                client.sync();
                client.readRowsToReadyForQuery();

                // 1a. Negative valueSize = -2.
                client.sendBindSingleRawValueLen("p_bad", "s_portal", -2);
                assertRejectedNamedPortal(client, "p_bad", "invalid bind variable value size [variableIndex=0, valueSize=-2]");

                // 1b. Oversized valueSize = 1_000_000.
                client.sendBindSingleRawValueLen("p_bad", "s_portal", 1_000_000);
                assertRejectedNamedPortal(client, "p_bad", "bind variable value is beyond the message limit [variableIndex=0, valueSize=1000000]");

                // 1c. Missing value-length field (declares 1 parameter with 0 value bytes).
                ByteBuffer missingLen = ByteBuffer.allocate(Short.BYTES);
                missingLen.putShort((short) 1);
                client.sendRawBind("p_bad", "s_portal", 0, missingLen.array());
                assertRejectedNamedPortal(client, "p_bad", "malformed bind variable");

                // 1d. Valid parameter value followed by truncated result format codes.
                byte[] okBytes = "ok".getBytes(StandardCharsets.UTF_8);
                ByteBuffer badSelectFormats = ByteBuffer.allocate(
                        Short.BYTES + Integer.BYTES + okBytes.length + Short.BYTES + Short.BYTES
                );
                badSelectFormats.putShort((short) 1);              // 1 parameter value
                badSelectFormats.putInt(okBytes.length);
                badSelectFormats.put(okBytes);
                badSelectFormats.putShort((short) 2);              // declares 2 result format codes
                badSelectFormats.putShort(RawPGClient.FORMAT_TEXT); // only 1 provided
                client.sendRawBind("p_bad", "s_portal", 0, badSelectFormats.array());
                assertRejectedNamedPortal(client, "p_bad", "invalid result set format code count [value=2]");

                // Portal name p_bad must not be occupied after rejected Binds: binding it validly succeeds,
                // and a duplicate Bind for the live portal returns "portal already exists".
                client.sendBindStrings("p_bad", "s_portal", "ok");
                client.execute("p_bad");
                client.sync();
                ObjList<ObjList<String>> rows = client.readRowsToReadyForQuery();
                Assert.assertEquals(1, rows.size());
                Assert.assertEquals("ok", rows.getQuick(0).getQuick(0));

                client.sendBindStrings("p_bad", "s_portal", "dup");
                client.sync();
                TestUtils.assertContains(
                        client.readErrorToReadyForQuery(),
                        "portal already exists [namedPortal=p_bad]"
                );

                client.closePortal("p_bad");
                client.sync();
                client.readRowsToReadyForQuery();

                // 2. Unnamed statement + named portal with rejected Bind, then valid Bind.
                client.sendParse("", "SELECT $1::varchar", 0, 0, 0);
                client.sendBindSingleRawValueLen("p_from_unnamed", "", -2);
                assertRejectedNamedPortal(client, "p_from_unnamed", "invalid bind variable value size [variableIndex=0, valueSize=-2]");

                client.sendParse("", "SELECT $1::varchar", 0, 0, 0);
                client.sendBindStrings("p_from_unnamed", "", "from_unnamed");
                client.execute("p_from_unnamed");
                client.sync();
                rows = client.readRowsToReadyForQuery();
                Assert.assertEquals(1, rows.size());
                Assert.assertEquals("from_unnamed", rows.getQuick(0).getQuick(0));

                client.closePortal("p_from_unnamed");
                client.sync();
                client.readRowsToReadyForQuery();

                // 3. Named statement + unnamed portal with rejected Bind, then Describe('S') + Execute("").
                //    Must not dereference null arena pointer or corrupt prior bind state on the named statement.
                client.sendParse("s_unnamed_portal", "SELECT $1::varchar", 0, 0, 0);
                client.sync();
                client.readRowsToReadyForQuery();

                client.sendBindSingleRawValueLen("", "s_unnamed_portal", -2);
                client.sync();
                TestUtils.assertContains(
                        client.readErrorToReadyForQuery(),
                        "invalid bind variable value size [variableIndex=0, valueSize=-2]"
                );

                client.describeStatement("s_unnamed_portal");
                client.execute("");
                client.sync();
                rows = client.readRowsToReadyForQuery();
                Assert.assertEquals(1, rows.size());
                Assert.assertNull(rows.getQuick(0).getQuick(0));

                // Bind s_unnamed_portal validly, then send a failing 2-parameter Bind and confirm
                // the previously bound value and parameter count remain intact.
                client.sendBindStrings("", "s_unnamed_portal", "kept");
                client.execute("");
                client.sync();
                rows = client.readRowsToReadyForQuery();
                Assert.assertEquals(1, rows.size());
                Assert.assertEquals("kept", rows.getQuick(0).getQuick(0));

                byte[] v1 = "v1".getBytes(StandardCharsets.UTF_8);
                ByteBuffer twoParamsSecondBad = ByteBuffer.allocate(
                        Short.BYTES + Integer.BYTES + v1.length + Integer.BYTES + Short.BYTES
                );
                twoParamsSecondBad.putShort((short) 2);
                twoParamsSecondBad.putInt(v1.length);
                twoParamsSecondBad.put(v1);
                twoParamsSecondBad.putInt(-2);
                twoParamsSecondBad.putShort((short) 0);
                client.sendRawBind("", "s_unnamed_portal", 0, twoParamsSecondBad.array());
                client.sync();
                TestUtils.assertContains(
                        client.readErrorToReadyForQuery(),
                        "invalid bind variable value size [variableIndex=1, valueSize=-2]"
                );

                client.describeStatement("s_unnamed_portal");
                client.execute("");
                client.sync();
                rows = client.readRowsToReadyForQuery();
                Assert.assertEquals(1, rows.size());
                Assert.assertEquals("kept", rows.getQuick(0).getQuick(0));

                assertConnectionHealthy(client);
            }
        });
    }

    private static void assertConnectionHealthy(RawPGClient client) throws IOException {
        client.sendParse("", "SELECT 1", 0, 0, 0);
        ByteBuffer rest = ByteBuffer.allocate(2 * Short.BYTES);
        rest.putShort((short) 0); // 0 param values
        rest.putShort((short) 0); // 0 result format codes
        client.sendRawBind("", "", 0, rest.array());
        client.execute("");
        client.sync();
        ObjList<ObjList<String>> rows = client.readRowsToReadyForQuery();
        Assert.assertEquals(1, rows.size());
        Assert.assertEquals("1", rows.getQuick(0).getQuick(0));
    }

    private static void assertErrorAndHealthy(RawPGClient client, String expectedError) throws IOException {
        client.sync();
        TestUtils.assertContains(client.readErrorToReadyForQuery(), expectedError);
        assertConnectionHealthy(client);
    }

    private static void assertIntRows(ObjList<ObjList<String>> rows, int... expected) {
        Assert.assertEquals(expected.length, rows.size());
        for (int i = 0; i < expected.length; i++) {
            Assert.assertEquals(1, rows.getQuick(i).size());
            Assert.assertEquals(Integer.toString(expected[i]), rows.getQuick(i).getQuick(0));
        }
    }

    private static void assertRejectedNamedPortal(
            RawPGClient client,
            String portalName,
            String expectedBindError
    ) throws IOException {
        client.sync();
        TestUtils.assertContains(client.readErrorToReadyForQuery(), expectedBindError);

        client.execute(portalName);
        client.sync();
        TestUtils.assertContains(
                client.readErrorToReadyForQuery(),
                "portal does not exist [name=" + portalName + ']'
        );
        assertConnectionHealthy(client);
    }

    private static String buildInQuery(String prefix, String placeholder, int count, String suffix) {
        final StringBuilder sb = new StringBuilder(prefix.length() + count * 7 + suffix.length());
        sb.append(prefix);
        final boolean isNumbered = "$".equals(placeholder);
        for (int i = 1; i <= count; i++) {
            if (i > 1) {
                sb.append(',');
            }
            if (isNumbered) {
                sb.append('$').append(i);
            } else {
                sb.append(placeholder);
            }
        }
        sb.append(suffix);
        return sb.toString();
    }
}
